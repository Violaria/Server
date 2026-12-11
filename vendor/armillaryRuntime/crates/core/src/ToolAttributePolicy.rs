//! Reading and building the attributes a tool definition carries. Policy reads
//! these declarations from the definition; no policy names a tool.
use crate::{Fault, Result};
use ArmillaryProtocol::{
    SideEffect, ToolApproval, ToolApprovalKind, ToolAttributes, ToolScope, WorkflowRetrySafety,
};

/// A tool presented under `displayKey` that is captured, approved as its
/// Recipe says, grantable everywhere and recorded by its caller only. A call
/// that names no pinned definition is recorded with these under its own name.
pub fn Plain(DisplayKey: &str) -> ToolAttributes {
    Declared(DisplayKey, ToolApprovalKind::Effect, ToolScope::Both)
}
/// `approval` is `never` for a read that no Recipe needs to gate, even when its
/// outcome is reconciled, and `effect` for a tool gated when the Recipe lists it.
pub fn Declared(DisplayKey: &str, Approval: ToolApprovalKind, Scope: ToolScope) -> ToolAttributes {
    ToolAttributes {
        DisplayKey: DisplayKey.into(),
        Approval: ToolApproval {
            Kind: Approval,
            Fault: None,
        },
        Scope,
        Capture: true,
        SelfRecorded: false,
        RetrySafety: None,
        Isolation: None,
    }
}
/// A tool that a Recipe allowing it must also list for approval. `fault` is
/// the code a Recipe or call without that approval is refused with.
pub fn AlwaysApproved(DisplayKey: &str, Fault: &str, Scope: ToolScope) -> ToolAttributes {
    ToolAttributes {
        Approval: ToolApproval {
            Kind: ToolApprovalKind::Always,
            Fault: Some(Fault.into()),
        },
        ..Declared(DisplayKey, ToolApprovalKind::Always, Scope)
    }
}
/// What a tool configured from outside declares: its `sideEffect` alone
/// decides whether a Recipe may gate it.
pub fn ByEffect(DisplayKey: &str, Effect: &SideEffect) -> ToolAttributes {
    let Approval = if *Effect == SideEffect::None {
        ToolApprovalKind::Never
    } else {
        ToolApprovalKind::Effect
    };
    Declared(DisplayKey, Approval, ToolScope::Both)
}

pub trait ToolAttributeRules: Sized {
    /// The same declaration for a tool whose calls and results stay out of
    /// verbatim memory capture.
    fn Uncaptured(self) -> Self;
    /// The same declaration for a tool that keeps its own durable, idempotent
    /// record of each call under the identity of the execution that made it.
    /// Such a call is recovered from that record: a caller does not scope its
    /// id again, and in a delegated execution its effect waits for no prepared
    /// preview and no approval the Recipe does not list.
    fn SelfRecorded(self) -> Self;
    /// The same declaration for a read that a workflow may repeat after a
    /// confirmed failure: calling it again has no effect beyond the read.
    fn ReadOnlyRetry(self) -> Self;
    /// Whether a delegated execution must hold a prepared preview and a live
    /// approval before it dispatches a call with this `effect`.
    fn GatesDelegatedEffect(&self, Effect: &SideEffect) -> bool;
    /// Whether a workflow node that may cause effects must find the tool
    /// listed for approval before it selects it with this `effect`.
    fn GatesNodeEffect(&self, Effect: &SideEffect) -> bool;
    /// Refuses a tool that always needs approval when `approved` does not list it.
    fn RequireApproval(&self, Name: &str, Approved: &[String]) -> Result<()>;
    /// Refuses a tool a delegated Agent may not be granted.
    fn RequireDelegable(&self, Name: &str) -> Result<()>;
}
impl ToolAttributeRules for ToolAttributes {
    fn Uncaptured(mut self) -> Self {
        self.Capture = false;
        self
    }
    fn SelfRecorded(mut self) -> Self {
        self.SelfRecorded = true;
        self
    }
    fn ReadOnlyRetry(mut self) -> Self {
        self.RetrySafety = Some(WorkflowRetrySafety::ReadOnly);
        self
    }
    fn GatesDelegatedEffect(&self, Effect: &SideEffect) -> bool {
        *Effect != SideEffect::None && !self.SelfRecorded
    }
    fn GatesNodeEffect(&self, Effect: &SideEffect) -> bool {
        *Effect != SideEffect::None && self.Approval.Kind != ToolApprovalKind::Never
    }
    fn RequireApproval(&self, Name: &str, Approved: &[String]) -> Result<()> {
        if self.Approval.Kind != ToolApprovalKind::Always
            || Approved.iter().any(|ApprovedName| ApprovedName == Name)
        {
            return Ok(());
        }
        let Fault = self
            .Approval
            .Fault
            .as_deref()
            .expect("an always-approved tool names its fault");
        Err(Fault::New(Fault, "This tool requires explicit approval").Param("Tool", Name))
    }
    fn RequireDelegable(&self, Name: &str) -> Result<()> {
        if self.Scope == ToolScope::Main {
            return Err(Fault::New(
                "Agent.Permission",
                "This tool acts on main-Session state and cannot be granted to an Agent",
            )
            .Param("Tool", Name));
        }
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn AnAlwaysApprovedToolIsRefusedWithItsOwnFaultUnlessListed() {
        let Tool = AlwaysApproved("Command", "Permission.ExecApproval", ToolScope::Both);
        assert_eq!(
            Tool.RequireApproval("Exec", &[]).unwrap_err().Code,
            "Permission.ExecApproval"
        );
        Tool.RequireApproval("Exec", &["Exec".into()]).unwrap();
        Plain("Read").RequireApproval("Read", &[]).unwrap();
    }

    #[test]
    fn OnlyMainScopedToolsAreWithheldFromAgents() {
        let Main = Declared("skill", ToolApprovalKind::Never, ToolScope::Main);
        assert_eq!(
            Main.RequireDelegable("Skill").unwrap_err().Code,
            "Agent.Permission"
        );
        Plain("Read").RequireDelegable("Read").unwrap();
        assert!(!Main.clone().Uncaptured().Capture);
    }

    #[test]
    fn OnlyEffectsWithoutAnOwnRecordAreGatedInDelegatedExecutions() {
        let Write = Plain("Write");
        assert!(Write.GatesDelegatedEffect(&SideEffect::Reconcile));
        assert!(!Write.GatesDelegatedEffect(&SideEffect::None));
        let Control =
            Declared("Agent.Start", ToolApprovalKind::Effect, ToolScope::Both).SelfRecorded();
        assert!(!Control.GatesDelegatedEffect(&SideEffect::Idempotent));
    }

    #[test]
    fn ANodeEffectIsGatedUnlessItsToolNeverNeedsApproval() {
        let Control =
            Declared("Agent.Start", ToolApprovalKind::Effect, ToolScope::Both).SelfRecorded();
        assert!(Control.GatesNodeEffect(&SideEffect::Idempotent));
        let Research = Declared("Research.Search", ToolApprovalKind::Never, ToolScope::Both)
            .Uncaptured()
            .SelfRecorded();
        assert!(!Research.GatesNodeEffect(&SideEffect::Reconcile));
        assert!(!Plain("Read").GatesNodeEffect(&SideEffect::None));
    }

    #[test]
    fn OnlyAnExplicitDeclarationAllowsRetry() {
        assert_eq!(Plain("Read").RetrySafety, None);
        assert_eq!(ByEffect("Mcp.Read", &SideEffect::None).RetrySafety, None);
        assert_eq!(
            Plain("Read").ReadOnlyRetry().RetrySafety,
            Some(WorkflowRetrySafety::ReadOnly)
        );
    }
}
