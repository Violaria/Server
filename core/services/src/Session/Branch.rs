use super::*;
pub(crate) fn BranchId(Caller: &Caller, Session: &str, Key: &str) -> String {
    let Identity = ArmillaryServerPorts::Digest(
        &ArmillaryServerPorts::StableJson::ToVec(&json!([Session, Caller.PrincipalId(), Key]))
            .expect("JSON"),
    );
    format!("branch-{Identity}")
}
impl SessionService {
    pub async fn CreateSessionBranch(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: SessionBranchRequest,
    ) -> Result<SessionBranchReceipt> {
        self.BranchWithBinding(Caller, Session, Key, Request, None)
            .await
    }
    pub(crate) async fn BranchWithBinding(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: SessionBranchRequest,
        Binding: Option<&ArmillaryStore::SandboxBinding>,
    ) -> Result<SessionBranchReceipt> {
        self.Identity.Reach(Caller, Session).await?;
        if self.Store.SandboxBound(Session).await? != Binding.is_some() {
            return Err(Fault::New(
                "Sandbox.NotGranted",
                "Branch requires its own sandbox selection",
            ));
        }
        ValidateDocument("SessionBranchRequest", &json!(&Request))
            .map_err(|_| Fault::New("Request.Invalid", "Invalid Session branch request"))?;
        if Key.is_empty() || Key.len() > 128 || Key.bytes().any(|Byte| !Byte.is_ascii_graphic()) {
            return Err(Fault::New(
                "Request.Invalid",
                "Invalid branch idempotency key",
            ));
        }
        let Source = self.Store.Session(Session).await?;
        if Source.Anonymous == Some(true) {
            return Err(Fault::New(
                "Session.Anonymous",
                "An anonymous Session cannot be branched",
            ));
        }
        let Target = BranchId(Caller, Session, Key);
        if let Some(Receipt) = self
            .Store
            .ExistingBranch(&Target, &Source.Id, &Request)
            .await?
        {
            if let Some(Binding) = Binding
                && !self
                    .Identity
                    .SessionBinding(Caller, &Target)
                    .await?
                    .is_some_and(|B| B.SameSelection(&Binding.Selection))
            {
                return Err(Fault::New(
                    "Idempotency.Conflict",
                    "Sandbox selection changed",
                ));
            }
            return Ok(Receipt);
        }
        let (Snapshot, Model) = self
            .Configuration
            .FreezeBoundSession(
                Caller,
                &Target,
                crate::Configuration::SessionChoice {
                    Recipe: &Source.Recipe,
                    Workspace: Binding.map_or(&Source.WorkspaceId, |B| &B.Identity.FolderId),
                    Model: Source.Model.as_ref().map(|Model| Model.Id.as_str()),
                    Controls: Source.Controls.as_ref(),
                },
                Binding,
            )
            .await?;
        let Terms = ArmillaryStore::SessionTerms {
            Lifetime: SessionLifetime::Persistent,
            Model,
            Controls: Source.Controls.clone(),
            PrincipalId: Caller.PrincipalId().map(Into::into),
            WorktreeId: None,
            Anonymous: false,
        };
        self.Store
            .CreateBoundBranch(&Target, &Source, &Request, Snapshot, &Terms, Binding)
            .await
    }
}
