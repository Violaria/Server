use super::*;
impl SessionService {
    pub async fn CreateSessionBranch(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: SessionBranchRequest,
    ) -> Result<SessionBranchReceipt> {
        self.Identity.Reach(Caller, Session).await?;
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
        let Identity = ArmillaryServerPorts::Digest(
            &ArmillaryServerPorts::StableJson::ToVec(&json!([Session, Caller.PrincipalId(), Key]))
                .expect("JSON"),
        );
        let Target = format!("branch-{Identity}");
        if let Some(Receipt) = self
            .Store
            .ExistingBranch(&Target, &Source.Id, &Request)
            .await?
        {
            return Ok(Receipt);
        }
        let (Snapshot, Model) = self
            .Configuration
            .FreezeSession(
                Caller,
                &Target,
                &Source.Recipe,
                &Source.WorkspaceId,
                Source.Model.as_ref().map(|Model| Model.Id.as_str()),
                Source.Controls.as_ref(),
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
            .CreateBranch(&Target, &Source, &Request, Snapshot, &Terms)
            .await
    }
}
