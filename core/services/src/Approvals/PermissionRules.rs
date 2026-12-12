//! Permission rules: what the Host approves without asking. Granting one
//! requires the scope `approvals:auto`, as the `approveAll` mode does.
use crate::*;
use ArmillaryProtocol::{
    ApprovalDecision, PermissionRuleCreate, PermissionRuleList, PermissionRuleView,
};
use ArmillaryStore::RuleGrant;

/// The grant a decision asks for.
pub(crate) fn Grant<'a>(
    Caller: &'a Caller,
    Request: &'a ApprovalDecision,
) -> Result<Option<RuleGrant<'a>>> {
    let Some(Scope) = Request.Remember.as_deref() else {
        return Ok(None);
    };
    crate::ApprovalModes::RequireAutomaticApproval(Caller)?;
    Ok(Some(RuleGrant {
        Scope,
        CreatedBy: Caller.Owner(),
    }))
}

impl ApprovalService {
    /// The rules of the Workspaces the caller may reach.
    pub async fn PermissionRules(&self, Caller: &Caller) -> Result<PermissionRuleList> {
        let mut Items = Vec::new();
        let Places = self.Identity.Places().await?;
        for View in self.Store.PermissionRules().await? {
            if Places.Allows(Caller, &View.WorkspaceId) {
                Items.push(View);
            } else if Places.Managed(&View.WorkspaceId)
                && let Some(Id) = &View.SessionId
                && self
                    .Identity
                    .Reach(Caller, Id)
                    .await
                    .is_ok_and(|S| S.WorkspaceId == View.WorkspaceId)
            {
                Items.push(View);
            }
        }
        Ok(PermissionRuleList { Items })
    }
    pub async fn AddPermissionRule(
        &self,
        Caller: &Caller,
        Request: &PermissionRuleCreate,
    ) -> Result<PermissionRuleView> {
        crate::ApprovalModes::RequireAutomaticApproval(Caller)?;
        ArmillaryProtocol::ValidateDocument("PermissionRuleCreate", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let Workspace = &Request.WorkspaceId;
        self.Identity
            .Placed(Caller, Workspace)
            .await
            .map_err(|_| Fault::New("Workspace.NotFound", "Workspace does not exist"))?;
        if let Some(Session) = &Request.SessionId
            && self.Identity.Reach(Caller, Session).await?.WorkspaceId != *Workspace
        {
            return Err(Fault::New(
                "PermissionRule.Invalid",
                "The Session belongs to another Workspace",
            ));
        }
        self.Store
            .AddPermissionRule(
                &Request.Rule,
                Workspace,
                Request.SessionId.as_deref(),
                Caller.Owner(),
            )
            .await
    }
    pub async fn RemovePermissionRule(&self, Caller: &Caller, Rule: &str) -> Result<()> {
        let Known = self.PermissionRules(Caller).await?;
        if !Known.Items.iter().any(|View| View.Id == Rule) {
            return Err(Fault::New(
                "PermissionRule.NotFound",
                "Permission rule does not exist",
            ));
        }
        self.Store.RemovePermissionRule(Rule).await
    }
}
