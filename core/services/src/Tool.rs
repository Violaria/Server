use crate::*;
pub(crate) mod Hooks;
pub(crate) mod LanguageObservation;

pub struct ToolService {
    Store: Store,
    Identity: Arc<IdentityService>,
    Research: Arc<Research::Research>,
    Hooks: Arc<Hooks::Hooks>,
    Tools: Arc<Agents::AgentTools>,
    pub Capabilities: Arc<Capabilities>,
    pub Mcp: Arc<ArmillaryTools::Mcp::Mcp>,
}

impl ToolService {
    pub fn McpConnections(&self) -> McpConnectionList {
        self.Mcp.List()
    }
    pub async fn ProbeMcp(&self, Id: &str) -> Result<McpDiscovery> {
        self.Mcp.Probe(Id).await
    }
    pub fn ToolDefinitions(&self) -> Vec<ToolDefinition> {
        self.Tools.Describe()
    }
    pub async fn SessionCapabilities(
        &self,
        Caller: &Caller,
        Session: &str,
    ) -> Result<SessionCapabilities> {
        self.Identity.Reach(Caller, Session).await?;
        let Snapshot = self.Store.SessionSnapshot(Session).await?;
        Ok(SessionCapabilities {
            SessionId: Session.into(),
            Bindings: CapabilityRouting::SessionBindings(Snapshot),
        })
    }

    pub fn ResearchCapabilities(&self) -> ResearchCapabilities {
        self.Research.Capabilities()
    }

    pub(super) fn New(
        Store: Store,
        Identity: Arc<IdentityService>,
        Research: Arc<Research::Research>,
        Hooks: Arc<Hooks::Hooks>,
        Tools: Arc<Agents::AgentTools>,
        Capabilities: Arc<Capabilities>,
        Mcp: Arc<ArmillaryTools::Mcp::Mcp>,
    ) -> Self {
        Self {
            Store,
            Identity,
            Research,
            Hooks,
            Tools,
            Capabilities,
            Mcp,
        }
    }
    pub(crate) fn Engine(&self) -> &Arc<Agents::AgentTools> {
        &self.Tools
    }
    pub(crate) fn HookRegistry(&self) -> &Arc<Hooks::Hooks> {
        &self.Hooks
    }
    #[cfg(test)]
    pub(crate) fn ResearchRegistry(&self) -> &Arc<Research::Research> {
        &self.Research
    }
}
