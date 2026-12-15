use crate::Execution;
use crate::Orchestration::{AgentExecutor, Executors, RunAction, RunExecutor};
use crate::{AgentJournal, Result, RunJournal, Runtime, SessionContext};
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;

struct Runs;
struct Agents;

pub fn Executors() -> Executors {
    Executors {
        Schedule: Arc::new(crate::Scheduling::Timers),
        Workflows: Arc::new(crate::Escapement::Escapement),
        Runs: Arc::new(Runs),
        Agents: Arc::new(Agents),
    }
}

#[async_trait]
impl RunExecutor for Runs {
    async fn Execute(
        &self,
        Services: &Runtime,
        Context: SessionContext,
        Journal: Arc<dyn RunJournal>,
        Action: RunAction<'_>,
    ) -> Result<()> {
        // Poll just one run future. In debug builds the three large branches
        // otherwise exhaust the worker stack during cold schema compilation.
        let (Workflow, Compaction) = match Action {
            RunAction::Generate => (None, None),
            RunAction::Workflow(Input) => (Some(Input), None),
            RunAction::Compact(Request) => (None, Some(Request)),
        };
        Box::pin(Execution(Services).RunSelected(Context, Journal, Workflow, Compaction)).await
    }
}

#[async_trait]
impl AgentExecutor for Agents {
    async fn Execute(
        &self,
        Services: &Runtime,
        Context: &SessionContext,
        Journal: &dyn AgentJournal,
        MaxTokensPerTurn: u64,
    ) -> Result<Value> {
        Execution(Services)
            .RunAgent(Context, Journal, MaxTokensPerTurn)
            .await
    }
}
