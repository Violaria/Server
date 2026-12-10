//! Permission rules: what the Host approves without asking. Granting one
//! requires the scope `approvals:auto`, as the `approveAll` mode does.
use crate::*;
use ArmillaryProtocol::{
    ApprovalDecision, PermissionRuleCreate, PermissionRuleList, PermissionRuleView,
};
use ArmillaryStore::RuleGrant;

/// The grant a decision asks for.
pub(crate) fn grant<'a>(
    caller: &'a Caller,
    request: &'a ApprovalDecision,
) -> Result<Option<RuleGrant<'a>>> {
    let Some(scope) = request.remember.as_deref() else {
        return Ok(None);
    };
    crate::ApprovalModes::requireAutomaticApproval(caller)?;
    Ok(Some(RuleGrant {
        scope,
        createdBy: caller.owner(),
    }))
}

impl Host {
    /// The rules of the Workspaces the caller may reach.
    pub async fn permissionRules(&self, caller: &Caller) -> Result<PermissionRuleList> {
        let mut items = self.store.permissionRules().await?;
        let places = self.places().await?;
        items.retain(|view| places.allows(caller, &view.workspaceId));
        Ok(PermissionRuleList { items })
    }
    pub async fn addPermissionRule(
        &self,
        caller: &Caller,
        request: &PermissionRuleCreate,
    ) -> Result<PermissionRuleView> {
        crate::ApprovalModes::requireAutomaticApproval(caller)?;
        ArmillaryProtocol::ValidateDocument("PermissionRuleCreate", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let workspace = &request.workspaceId;
        self.placed(caller, workspace)
            .await
            .map_err(|_| Fault::new("workspace.notFound", "Workspace does not exist"))?;
        if let Some(session) = &request.sessionId
            && self.reach(caller, session).await?.workspaceId != *workspace
        {
            return Err(Fault::new(
                "permissionRule.invalid",
                "The Session belongs to another Workspace",
            ));
        }
        self.store
            .addPermissionRule(
                &request.rule,
                workspace,
                request.sessionId.as_deref(),
                caller.owner(),
            )
            .await
    }
    pub async fn removePermissionRule(&self, caller: &Caller, rule: &str) -> Result<()> {
        let known = self.permissionRules(caller).await?;
        if !known.items.iter().any(|view| view.id == rule) {
            return Err(Fault::new(
                "permissionRule.notFound",
                "Permission rule does not exist",
            ));
        }
        self.store.removePermissionRule(rule).await
    }
}
