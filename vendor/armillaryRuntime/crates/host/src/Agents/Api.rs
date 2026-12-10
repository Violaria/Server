use super::*;
impl Host {
    pub async fn agents(&self, caller: &Caller, session: &str) -> Result<AgentList> {
        self.reach(caller, session).await?;
        self.store.agents(session).await
    }
    pub async fn agent(&self, caller: &Caller, session: &str, agent: &str) -> Result<AgentView> {
        self.reach(caller, session).await?;
        self.store.agent(session, agent).await
    }
    pub async fn acceptedAgent(
        &self,
        caller: &Caller,
        session: &str,
        key: &str,
    ) -> Result<Option<AgentAcceptance>> {
        self.reach(caller, session).await?;
        self.store.acceptedAgent(session, key).await
    }
    pub async fn agentExecution(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        execution: &str,
    ) -> Result<AgentExecution> {
        self.reach(caller, session).await?;
        self.store.agentExecution(session, agent, execution).await
    }
    pub async fn agentExecutions(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        after: u64,
    ) -> Result<AgentExecutionPage> {
        self.reach(caller, session).await?;
        self.store.agentExecutions(session, agent, after).await
    }
    pub async fn agentInbox(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        after: u64,
    ) -> Result<AgentInboxPage> {
        self.reach(caller, session).await?;
        self.store.agentInbox(session, agent, after).await
    }
    pub async fn acceptedAgentMessage(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        key: &str,
    ) -> Result<Option<AgentInboxMessage>> {
        self.reach(caller, session).await?;
        self.store.acceptedAgentMessage(session, agent, key).await
    }
    pub async fn agentActivities(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        execution: &str,
        after: u64,
    ) -> Result<AgentActivityPage> {
        self.reach(caller, session).await?;
        self.store
            .agentActivities(session, agent, execution, after)
            .await
    }
    pub async fn agentTranscript(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        execution: &str,
        after: u64,
    ) -> Result<AgentTranscriptPage> {
        self.reach(caller, session).await?;
        self.store
            .agentTranscript(session, agent, execution, after)
            .await
    }
    pub async fn reconcileAgent(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        execution: &str,
        key: &str,
        request: &AgentReconcileRequest,
    ) -> Result<AgentExecution> {
        self.reach(caller, session).await?;
        ArmillaryStore::withCommandActor(caller.actor(), async {
            self.store
                .reconcileAgentActivityKeyed(session, agent, execution, key, request)
                .await?;
            self.store.agentExecution(session, agent, execution).await
        })
        .await
    }
    pub async fn agentApproval(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        execution: &str,
        id: &str,
    ) -> Result<AgentApprovalView> {
        self.reach(caller, session).await?;
        self.store
            .agentApproval(session, agent, execution, id)
            .await
    }
    pub async fn decideAgentApproval(
        &self,
        caller: &Caller,
        session: &str,
        agent: &str,
        execution: &str,
        id: &str,
        request: &ApprovalDecision,
    ) -> Result<AgentApprovalView> {
        if !caller.hasScope(&Scope::ApprovalsWrite) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Deciding an approval requires approvals:write",
            ));
        }
        self.reach(caller, session).await?;
        ArmillaryProtocol::ValidateDocument("ApprovalDecision", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let grant = crate::PermissionRules::grant(caller, request)?;
        ArmillaryStore::withCommandActor(
            caller.actor(),
            self.store
                .decideAgentApproval(session, agent, execution, id, request, grant.as_ref()),
        )
        .await
    }
}
