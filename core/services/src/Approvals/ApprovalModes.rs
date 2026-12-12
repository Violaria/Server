//! A Session's approval mode: `approveAll` has the Host approve each approval
//! request of the Session when it is raised; `auto` has the Session's model
//! judge each request first. Setting either requires the scope
//! `approvals:auto`, which `approvals:write` does not include.
use crate::*;
use ArmillaryProtocol::{ApprovalMode, ApprovalModeUpdate, Scope, SessionApprovalMode};

/// Refuses a caller without `approvals:auto`.
pub(crate) fn RequireAutomaticApproval(Caller: &Caller) -> Result<()> {
    if Caller.HasScope(&Scope::ApprovalsAuto) {
        Ok(())
    } else {
        Err(Fault::New(
            "Auth.ScopeMissing",
            "The caller lacks the scope this operation requires",
        )
        .Param("Scope", json!("Approvals:Auto")))
    }
}

impl ApprovalService {
    pub async fn ApprovalMode(
        &self,
        Caller: &Caller,
        Session: &str,
    ) -> Result<SessionApprovalMode> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.ApprovalMode(Session).await
    }
    /// Sets the mode; switching to `approveAll` approves the Session's
    /// waiting requests.
    pub async fn SetApprovalMode(
        &self,
        Caller: &Caller,
        Session: &str,
        Update: ApprovalModeUpdate,
    ) -> Result<SessionApprovalMode> {
        self.Identity.Reach(Caller, Session).await?;
        if Update.Mode == ApprovalMode::Plan {
            if !Caller.HasScope(&Scope::ApprovalsWrite) {
                return Err(Fault::New(
                    "Auth.ScopeMissing",
                    "The caller lacks the scope this operation requires",
                )
                .Param("Scope", json!("Approvals:Write")));
            }
        } else {
            RequireAutomaticApproval(Caller)?;
        }
        let Mode = match Update.Mode {
            ApprovalMode::Ask => "Ask",
            ApprovalMode::ApproveAll => "ApproveAll",
            ApprovalMode::Plan => "Plan",
            ApprovalMode::Auto => "Auto",
        };
        self.Store
            .SetApprovalMode(Session, Mode, Caller.Owner())
            .await
    }
}
