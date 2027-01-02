//! A Run whose steps an external client decides. Each step is one tool call of
//! the Recipe and passes the same admission, approval and budget as a model's.
use crate::*;
use ArmillaryServerPorts::RunSteps::{Idle, StepAnswer};
use tokio::time::Instant;

impl Execution<'_> {
    pub(crate) async fn Drive(
        &self,
        Context: &SessionContext,
        Journal: &dyn RunJournal,
        Deadline: Instant,
        Parked: Option<ParkedToolTurn>,
    ) -> Result<()> {
        let Steps = &Context.Control.Steps;
        let Ended = self.TakeSteps(Context, Journal, Deadline, Parked).await;
        Steps.Close(Ended.as_ref().err());
        Ended
    }
    async fn TakeSteps(
        &self,
        Context: &SessionContext,
        Journal: &dyn RunJournal,
        Deadline: Instant,
        Parked: Option<ParkedToolTurn>,
    ) -> Result<()> {
        if let Some(Turn) = Parked {
            let mut Frozen = Context.clone();
            Frozen.Snapshot = Turn.Snapshot;
            let Batch =
                self.ExecuteBatch(&Frozen, Journal, &Turn.Calls, None, Some(&Turn.WaitingCall));
            self.Settled(&Frozen, Deadline, Batch).await?;
            self.CompletedTools(Journal, &Turn.Calls).await?;
        }
        loop {
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            let Until = Deadline.min(Instant::now() + Idle);
            let Next = tokio::select! {
                Next = Context.Control.Steps.Next(Until) => Next,
                () = Context.Control.Cancel.cancelled() => return Err(Fault::Cancelled()),
            };
            let Some(Call) = Next else {
                return Ok(());
            };
            // A step sent again after a restart already has its result.
            if Journal.SavedCall(&Call).await?.is_none() {
                self.Record(Context, Journal, Deadline, &Call).await?;
                let Calls = std::slice::from_ref(&Call);
                self.Settled(
                    Context,
                    Deadline,
                    self.ExecuteCalls(Context, Journal, Calls),
                )
                .await?;
                self.CompletedTools(Journal, Calls).await?;
            }
            let Result = Journal.SavedCall(&Call).await?.ok_or_else(|| {
                Fault::New("Tool.CallConflict", "The step has no recorded result")
            })?;
            Context.Control.Steps.Answer(StepAnswer {
                Picture: Context.Control.ScreenImage.Claim(Context, &Result),
                Result,
            });
        }
    }
    /// A pause between the check and the record waits like any other.
    async fn Record(
        &self,
        Context: &SessionContext,
        Journal: &dyn RunJournal,
        Deadline: Instant,
        Call: &ToolCall,
    ) -> Result<()> {
        loop {
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            match Journal.RecordStep(Call).await {
                Err(Error) if Error.Code == "Budget.Paused" => continue,
                Recorded => return Recorded,
            }
        }
    }
}
