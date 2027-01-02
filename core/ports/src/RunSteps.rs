//! The steps of a Run that an external client decides, handed over one at a time.
use super::*;
use std::time::Duration;
use tokio::sync::watch;

/// A driven Run without a new step for this long ends by itself.
pub const Idle: Duration = Duration::from_secs(600);

#[derive(Clone, Debug)]
pub struct StepAnswer {
    pub Result: ToolResult,
    /// The JPEG picture the step returned.
    pub Picture: Option<Vec<u8>>,
}
#[derive(Default)]
struct Slot {
    Driven: bool,
    Call: Option<ToolCall>,
    Answer: Option<StepAnswer>,
    Finished: bool,
    /// Why the Run takes no more steps.
    Ended: Option<Fault>,
}
pub struct Steps(watch::Sender<Slot>);
impl Default for Steps {
    fn default() -> Self {
        Self(watch::Sender::new(Slot::default()))
    }
}
fn Over() -> Fault {
    Fault::New(
        "Run.StepsEnded",
        "The Run has ended and takes no more steps",
    )
}
impl Steps {
    pub fn Open(&self) {
        self.0.send_modify(|Slot| Slot.Driven = true);
    }
    pub fn Driven(&self) -> bool {
        self.0.borrow().Driven
    }
    /// Hands over a step and waits for its result, at most `Wait`. The same call
    /// sent again keeps waiting for it, or receives its result once more.
    pub async fn Offer(&self, Call: &ToolCall, Wait: Duration) -> Result<Option<StepAnswer>> {
        let mut Watched = self.0.subscribe();
        let mut Outcome = Ok(());
        self.0.send_if_modified(|Slot| match &Slot.Call {
            Some(Current) if Current == Call => false,
            _ if Slot.Ended.is_some() || Slot.Finished || !Slot.Driven => {
                Outcome = Err(Over());
                false
            }
            Some(Current) if Current.Id == Call.Id => {
                Outcome = Err(Fault::New(
                    "Run.StepConflict",
                    "This step ID was used for another call",
                ));
                false
            }
            Some(_) if Slot.Answer.is_none() => {
                Outcome = Err(Fault::New(
                    "Run.StepConflict",
                    "The previous step is still running",
                ));
                false
            }
            _ => {
                Slot.Call = Some(Call.clone());
                Slot.Answer = None;
                true
            }
        });
        Outcome?;
        let Settled = Watched.wait_for(|Slot| {
            Slot.Ended.is_some()
                || Slot.Answer.is_some()
                || Slot
                    .Call
                    .as_ref()
                    .is_none_or(|Current| Current.Id != Call.Id)
        });
        let Ok(Settled) = tokio::time::timeout(Wait, Settled).await else {
            return Ok(None);
        };
        let Slot = Settled.map_err(|_| Over())?;
        match (&Slot.Call, &Slot.Answer, &Slot.Ended) {
            (Some(Current), Some(Answer), _) if Current.Id == Call.Id => Ok(Some(Answer.clone())),
            (_, _, Some(Fault)) => Err(Fault.clone()),
            _ => Err(Over()),
        }
    }
    /// The next step, or none when the client has finished or stays away.
    pub async fn Next(&self, Until: tokio::time::Instant) -> Option<ToolCall> {
        let mut Watched = self.0.subscribe();
        let Ready = Watched
            .wait_for(|Slot| Slot.Finished || (Slot.Call.is_some() && Slot.Answer.is_none()));
        let Slot = tokio::time::timeout_at(Until, Ready).await.ok()?.ok()?;
        Slot.Call.clone().filter(|_| Slot.Answer.is_none())
    }
    pub fn Answer(&self, Answer: StepAnswer) {
        self.0.send_modify(|Slot| Slot.Answer = Some(Answer));
    }
    /// The client sends no further step; one that is running still completes.
    pub fn Finish(&self) {
        self.0.send_modify(|Slot| Slot.Finished = true);
    }
    pub fn Close(&self, Cause: Option<&Fault>) {
        let Cause = match Cause {
            Some(Fault) => Fault.clone(),
            None => Over(),
        };
        self.0.send_modify(|Slot| Slot.Ended = Some(Cause));
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn Call(Id: &str, Name: &str) -> ToolCall {
        ToolCall {
            Id: Id.into(),
            Name: Name.into(),
            Arguments: json!({}),
        }
    }
    fn Answer(Call: &ToolCall) -> StepAnswer {
        StepAnswer {
            Result: ToolResult {
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content: json!({"Done":true}),
                IsError: false,
                Artifacts: vec![],
                Receipt: None,
                Skill: None,
            },
            Picture: None,
        }
    }
    const Short: Duration = Duration::from_millis(20);

    #[tokio::test]
    async fn AStepIsTakenOnceAndItsResultCanBeReadAgain() {
        let Ours = Steps::default();
        assert!(Ours.Offer(&Call("1", "A"), Short).await.is_err());
        Ours.Open();
        let First = Call("1", "A");
        assert!(Ours.Offer(&First, Short).await.unwrap().is_none());
        let Later = tokio::time::Instant::now() + Short;
        assert_eq!(Ours.Next(Later).await, Some(First.clone()));
        let Busy = Ours.Offer(&Call("2", "B"), Short).await.unwrap_err();
        assert_eq!(Busy.Code, "Run.StepConflict");
        Ours.Answer(Answer(&First));
        for _ in 0..2 {
            let Read = Ours.Offer(&First, Short).await.unwrap().unwrap();
            assert_eq!(Read.Result.CallId, "1");
        }
        let Reused = Ours.Offer(&Call("1", "B"), Short).await.unwrap_err();
        assert_eq!(Reused.Code, "Run.StepConflict");
        let Later = tokio::time::Instant::now() + Short;
        assert_eq!(Ours.Next(Later).await, None);
    }
    #[tokio::test]
    async fn AnEndedRunTellsTheWaitingClientWhy() {
        let Ours = Steps::default();
        Ours.Open();
        let First = Call("1", "A");
        let Long = Duration::from_secs(5);
        let (Waited, ()) = tokio::join!(Ours.Offer(&First, Long), async {
            Ours.Close(Some(&Fault::Cancelled()));
        });
        assert_eq!(Waited.unwrap_err().Code, "Run.Cancelled");
        Ours.Finish();
        assert!(Ours.Offer(&Call("2", "A"), Short).await.is_err());
    }
}
