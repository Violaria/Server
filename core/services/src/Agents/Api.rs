use super::*;
impl ServerCore {
    pub async fn Agents(&self, Caller: &Caller, Session: &str) -> Result<AgentList> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.Agents(Session).await
    }
    pub async fn Agent(&self, Caller: &Caller, Session: &str, Agent: &str) -> Result<AgentView> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.Agent(Session, Agent).await
    }
    pub async fn AcceptedAgent(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
    ) -> Result<Option<AgentAcceptance>> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.AcceptedAgent(Session, Key).await
    }
    pub async fn AgentExecution(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Execution: &str,
    ) -> Result<AgentExecution> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.AgentExecution(Session, Agent, Execution).await
    }
    pub async fn AgentExecutions(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        After: u64,
    ) -> Result<AgentExecutionPage> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.AgentExecutions(Session, Agent, After).await
    }
    pub async fn AgentInbox(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        After: u64,
    ) -> Result<AgentInboxPage> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.AgentInbox(Session, Agent, After).await
    }
    pub async fn AcceptedAgentMessage(
        &self,
        Caller: &Caller,
        Session: &str,
        Agent: &str,
        Key: &str,
    ) -> Result<Option<AgentInboxMessage>> {
        self.Identity.Reach(Caller, Session).await?;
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
        self.Identity.Reach(Caller, Session).await?;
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
        self.Identity.Reach(Caller, Session).await?;
        self.Store
            .AgentTranscript(Session, Agent, Execution, After)
            .await
    }
}
