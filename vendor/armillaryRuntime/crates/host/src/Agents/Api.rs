use super::*;
impl Host {
    pub async fn Agents(&self, Caller: &Caller, Session: &str) -> Result<AgentList> {
        self.Reach(Caller, Session).await?;
        self.Store.Agents(Session).await
    }
    pub async fn Agent(&self, Caller: &Caller, Session: &str, Agent: &str) -> Result<AgentView> {
        self.Reach(Caller, Session).await?;
        self.Store.Agent(Session, Agent).await
    }
    pub async fn AcceptedAgent(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
    ) -> Result<Option<AgentAcceptance>> {
        self.Reach(Caller, Session).await?;
        self.Store.AcceptedAgent(Session, Key).await
    }
    pub async fn AgentExecution(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
    ) -> Result<AgentExecution> {
        self.Reach(Caller, Session).await?;
        self.Store.AgentExecution(Session, Agent, Execution).await
    }
    pub async fn AgentExecutions(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        After: u64,
    ) -> Result<AgentExecutionPage> {
        self.Reach(Caller, Session).await?;
        self.Store.AgentExecutions(Session, Agent, After).await
    }
    pub async fn AgentInbox(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        After: u64,
    ) -> Result<AgentInboxPage> {
        self.Reach(Caller, Session).await?;
        self.Store.AgentInbox(Session, Agent, After).await
    }
    pub async fn AcceptedAgentMessage(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Key: &str,
    ) -> Result<Option<AgentInboxMessage>> {
        self.Reach(Caller, Session).await?;
        self.Store.AcceptedAgentMessage(Session, Agent, Key).await
    }
    pub async fn AgentActivities(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        After: u64,
    ) -> Result<AgentActivityPage> {
        self.Reach(Caller, Session).await?;
        self.Store
            .AgentActivities(Session, Agent, Execution, After)
            .await
    }
    pub async fn AgentTranscript(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        After: u64,
    ) -> Result<AgentTranscriptPage> {
        self.Reach(Caller, Session).await?;
        self.Store
            .AgentTranscript(Session, Agent, Execution, After)
            .await
    }
    pub async fn ReconcileAgent(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Key: &str,
        Request: &AgentReconcileRequest,
    ) -> Result<AgentExecution> {
        self.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store
                .ReconcileAgentActivityKeyed(Session, Agent, Execution, Key, Request)
                .await?;
            self.Store.AgentExecution(Session, Agent, Execution).await
        })
        .await
    }
    pub async fn AgentApproval(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Id: &str,
    ) -> Result<AgentApprovalView> {
        self.Reach(Caller, Session).await?;
        self.Store
            .AgentApproval(Session, Agent, Execution, Id)
            .await
    }
    pub async fn DecideAgentApproval(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Id: &str,
        Request: &ApprovalDecision,
    ) -> Result<AgentApprovalView> {
        if !Caller.HasScope(&Scope::ApprovalsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Deciding an approval requires approvals:write",
            ));
        }
        self.Reach(Caller, Session).await?;
        ArmillaryProtocol::ValidateDocument("ApprovalDecision", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let Grant = crate::PermissionRules::Grant(Caller, Request)?;
        ArmillaryStore::WithCommandActor(
            Caller.Actor(),
            self.Store
                .DecideAgentApproval(Session, Agent, Execution, Id, Request, Grant.as_ref()),
        )
        .await
    }
}
