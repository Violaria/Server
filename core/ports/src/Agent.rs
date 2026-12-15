//! Durable node-local model/tool progress. The Host owns persistence and lifetime.
use crate::*;

pub struct AgentState {
    pub Messages: Vec<Message>,
    pub Turns: u64,
    /// Actual completed usage plus reservations for unconfirmed sampling.
    pub ChargedTokens: u64,
}
#[async_trait]
pub trait AgentJournal: ContextJournal + ToolJournal {
    /// Reuse an accepted but unpublished result under the current journal fence.
    /// Unknown dispatched work must fail here instead of creating another sample.
    async fn PendingModel(&self) -> Result<Option<SamplingReservation>>;

    async fn State(&self) -> Result<AgentState>;
    async fn ReserveModel(&self, Tokens: u64) -> Result<String>;
    async fn ReserveSelectedModel(&self, Tokens: u64, Selection: Option<&str>) -> Result<String>;
    async fn CommitModel(&self, Reservation: &str, Output: &ModelOutput) -> Result<()>;
    fn AutomaticCompaction(&self) -> Option<&dyn CompactionJournal>;
    /// Workflow steps inherit their Job deadline.
    async fn Deadline(&self) -> Result<Option<tokio::time::Instant>>;
}
impl Runtime {
    pub async fn RunNodeTool(
        &self,
        Context: &SessionContext,
        Journal: &dyn ToolJournal,
        Call: &ToolCall,
    ) -> Result<ToolResult> {
        self.RunNodeToolAttempt(Context, Journal, Call)
            .await
            .map(|(Result, _)| Result)
    }
    /// Returns trusted executor failure evidence alongside the ordinary committed result.
    pub async fn RunNodeToolAttempt(
        &self,
        Context: &SessionContext,
        Journal: &dyn ToolJournal,
        Call: &ToolCall,
    ) -> Result<(ToolResult, Option<Fault>)> {
        let Failures = self
            .ExecuteCallsWithFailures(Context, Journal, std::slice::from_ref(Call))
            .await?;
        Journal
            .Messages()
            .await?
            .iter()
            .flat_map(|Message| &Message.Blocks)
            .filter_map(|Block| Block.ToolResult.as_ref())
            .find(|Result| Result.CallId == Call.Id)
            .cloned()
            .map(|Result| (Result, Failures.into_iter().next()))
            .ok_or_else(|| {
                Fault::New(
                    "Workflow.ToolResult",
                    "Committed node tool result is missing",
                )
            })
    }
}
