//! How long a run operates phones and computer screens. The time between two
//! calls counts while the run keeps going, and an exhausted allowance ends it.
use super::*;
use ArmillaryProtocol::ScreenTimeUse;
use ArmillaryStore::ScreenActivity;
use std::time::Instant;

/// Two calls further apart are separate pieces of work.
const Pause: Duration = Duration::from_secs(60);

/// When the last call of each run ended.
#[derive(Default)]
pub(super) struct Clock(Mutex<BTreeMap<(String, String), Instant>>);
impl Clock {
    /// The time since the last call ended, or since this one started.
    async fn Lap(&self, Context: &SessionContext, Started: Instant) -> Duration {
        let Now = Instant::now();
        let Key = (Context.SessionId.clone(), Context.RunId.clone());
        let From = match self.0.lock().await.insert(Key, Now) {
            Some(Last) if Started.saturating_duration_since(Last) < Pause => Last,
            _ => Started,
        };
        Now.saturating_duration_since(From)
    }
    pub(super) async fn End(&self, Session: &str, Run: &str) {
        self.0.lock().await.remove(&(Session.into(), Run.into()));
    }
}
/// What a model or a speaker learns once the allowance is used up.
pub(crate) fn Exhausted(Use: &ScreenTimeUse) -> Fault {
    Fault::New(
        "ScreenTime.Exhausted",
        "The listening and operating time set by the user is used up. Stop and tell the user. Only the user can raise the limit, on the devices page.",
    )
    .Param("Scope", json!(Use.Scope))
    .Param("LimitMs", Use.LimitMs)
}
pub(crate) fn Spent(Use: &ScreenTimeUse) -> bool {
    Use.UsedMs >= Use.LimitMs
}
pub(crate) fn Half(Use: &ScreenTimeUse) -> bool {
    Use.UsedMs.saturating_mul(2) >= Use.LimitMs
}
impl JobManager {
    /// Runs one phone or screen call within the allowance and counts its time.
    pub(super) async fn WithinAllowance(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Work: impl Future<Output = Result<ToolResult>> + Send,
    ) -> Result<ToolResult> {
        let Caller = self.Store.RunDispatchCaller(&Context.RunId).await?;
        let Owner = Caller.Owner();
        let Allowance = || self.Store.ScreenAllowance(Owner, &Context.SessionId);
        if let Some(Use) = Allowance().await?.filter(Spent) {
            return Ok(ToolResult(Call, Err(Exhausted(&Use))));
        }
        let Started = Instant::now();
        let Outcome = Work.await;
        let Lap = self.Clock.Lap(Context, Started).await;
        let Counted = self
            .Store
            .ChargeScreenTime(Owner, &Context.SessionId, ScreenActivity::Operate, Lap)
            .await;
        // The step already happened, so its result stands either way.
        let Use = match Counted {
            Ok(()) => Allowance().await,
            Err(Error) => Err(Error),
        };
        let mut Outcome = Outcome?;
        match Use {
            Ok(Some(Use)) if Half(&Use) && Outcome.Content.is_object() => {
                Outcome.Content["Allowance"] = json!(Use);
            }
            Ok(_) => {}
            Err(Error) => eprintln!("Operating time was not counted: {}", Error.Code),
        }
        Ok(Outcome)
    }
}
