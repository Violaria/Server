use crate::Execution;
use crate::Orchestration::{AgentExecutor, Executors, RunAction, RunExecutor};
use crate::{AgentJournal, Journal, Result, Runtime, SessionContext};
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
        Journal: Arc<dyn Journal>,
        Action: RunAction<'_>,
    ) -> Result<()> {
        match Action {
            RunAction::Generate => Execution(Services).Run(Context, Journal).await,
            RunAction::Workflow(Workflow) => {
                Execution(Services)
                    .RunWorkflow(Context, Journal, Workflow)
                    .await
            }
            RunAction::Compact(Request) => {
                Execution(Services)
                    .RunCompaction(Context, Journal, Request)
                    .await
            }
        }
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
