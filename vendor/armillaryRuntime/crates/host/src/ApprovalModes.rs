//! A Session's approval mode: `approveAll` has the Host approve each approval
//! request of the Session when it is raised; `auto` has the Session's model
//! judge each request first. Setting either requires the scope
//! `approvals:auto`, which `approvals:write` does not include.
use crate::*;
use ArmillaryProtocol::{ApprovalMode, ApprovalModeUpdate, Scope, SessionApprovalMode};

/// Refuses a caller without `approvals:auto`.
pub(crate) fn requireAutomaticApproval(caller: &Caller) -> Result<()> {
    if caller.hasScope(&Scope::ApprovalsAuto) {
        Ok(())
    } else {
        Err(Fault::new(
            "auth.scopeMissing",
            "The caller lacks the scope this operation requires",
        )
        .param("scope", json!("approvals:auto")))
    }
}

impl Host {
    pub async fn approvalMode(
        &self,
        caller: &Caller,
        session: &str,
    ) -> Result<SessionApprovalMode> {
        self.reach(caller, session).await?;
        self.store.approvalMode(session).await
    }
    /// Sets the mode; switching to `approveAll` approves the Session's
    /// waiting requests.
    pub async fn setApprovalMode(
        &self,
        caller: &Caller,
        session: &str,
        update: ApprovalModeUpdate,
    ) -> Result<SessionApprovalMode> {
        self.reach(caller, session).await?;
        if update.mode == ApprovalMode::Plan {
            if !caller.hasScope(&Scope::ApprovalsWrite) {
                return Err(Fault::new(
                    "auth.scopeMissing",
                    "The caller lacks the scope this operation requires",
                )
                .param("scope", json!("approvals:write")));
            }
        } else {
            requireAutomaticApproval(caller)?;
        }
        let mode = match update.mode {
            ApprovalMode::Ask => "ask",
            ApprovalMode::ApproveAll => "approveAll",
            ApprovalMode::Plan => "plan",
            ApprovalMode::Auto => "auto",
        };
        self.store
            .setApprovalMode(session, mode, caller.owner())
            .await
    }
}
