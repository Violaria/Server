//! Active main Runs only. A handoff is neither a user input nor a new model call.
use super::*;
use std::sync::{Mutex as Lock, MutexGuard};

pub(crate) enum Interest<'a> {
    List,
    Target(&'a str, &'a str, &'a PhoneAction),
    CheckOnly,
}
impl Interest<'_> {
    pub(crate) fn Includes(&self, View: &PhoneView) -> bool {
        match self {
            Self::List => true,
            Self::Target(Id, Package, Action) => {
                View.PhoneId == *Id
                    && View
                        .Applications
                        .iter()
                        .any(|App| App.Package == *Package && App.Actions.contains(Action))
            }
            Self::CheckOnly => false,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Human,
    Paused,
    Released,
}
impl State {
    fn Instruction(self) -> &'static str {
        match self {
            Self::Human => {
                "A human has taken control. Stop using this terminal. Do not retry. Wait for release."
            }
            Self::Paused => {
                "The operator paused automation. Stop using this terminal. Do not retry. Wait for resumption."
            }
            Self::Released => {
                "Human control or pause ended. Previous observations are invalid. Use PhoneObserve again before acting. Check the current result and never repeat a previous action automatically."
            }
        }
    }
}

#[derive(Clone)]
struct Change {
    Phone: String,
    Tool: String,
    Revision: u64,
    State: State,
}

struct Watch {
    Owner: String,
    Revision: u64,
    Tool: String,
    State: State,
    Pending: bool,
}
impl Watch {
    fn Update(&mut self, State: State) {
        if self.State != State {
            self.State = State;
            self.Pending = true;
        }
    }
}

#[derive(Default)]
struct Inbox {
    Phones: BTreeMap<String, Watch>,
    Turn: Option<u64>,
    Batch: Vec<Change>,
}
impl Inbox {
    fn Batch(&mut self, Turn: u64, Replay: bool) -> Vec<Change> {
        if self.Turn != Some(Turn) {
            if Replay {
                return Vec::new();
            }
            self.Turn = Some(Turn);
            self.Batch = self
                .Phones
                .iter_mut()
                .filter_map(|(Id, W)| {
                    std::mem::take(&mut W.Pending).then(|| Change {
                        Phone: Id.clone(),
                        Revision: W.Revision,
                        Tool: W.Tool.clone(),
                        State: W.State,
                    })
                })
                .collect();
        }
        self.Batch.clone()
    }
}

type Runs = BTreeMap<(String, String), Inbox>;
#[derive(Default)]
pub(crate) struct Changes(Lock<Runs>);
impl Changes {
    fn Runs(&self) -> MutexGuard<'_, Runs> {
        ArmillaryServerPorts::RecoverLock(&self.0)
    }
    pub(crate) fn Follow(
        &self,
        Context: &SessionContext,
        Owner: &str,
        Tool: &str,
        R: &PhoneResource,
        View: &PhoneView,
    ) {
        let mut Runs = self.Runs();
        let Inbox = Runs
            .entry((Context.SessionId.clone(), Context.RunId.clone()))
            .or_default();
        let Watch = Inbox
            .Phones
            .entry(View.PhoneId.clone())
            .or_insert_with(|| Watch {
                Owner: Owner.to_owned(),
                Revision: R.BindingRevision,
                Tool: Tool.to_owned(),
                State: State::Released,
                Pending: false,
            });
        if Watch.Owner != Owner || Watch.Revision != R.BindingRevision {
            return;
        }
        Watch.Tool = Tool.to_owned();
        if R.Control == "Paused" {
            Watch.Update(State::Paused);
        } else if View.State == PhoneState::Human && R.Control != "Returned" {
            Watch.Update(State::Human);
        } else if View.State == PhoneState::Connected {
            Watch.Update(State::Released);
        }
    }
    pub(crate) fn Confirmed(&self, Owner: &str, Id: &str, Control: &str) {
        let Next = match Control {
            "Human" | "Local" => State::Human,
            "Paused" => State::Paused,
            "Returned" | "Ready" | "Busy" => State::Released,
            _ => return,
        };
        for Inbox in self.Runs().values_mut() {
            if let Some(W) = Inbox.Phones.get_mut(Id)
                && W.Owner == Owner
            {
                W.Update(Next);
            }
        }
    }
    pub(super) fn End(&self, Session: &str, Run: &str) {
        self.Runs().remove(&(Session.to_owned(), Run.to_owned()));
    }
}

impl JobManager {
    pub(crate) async fn PhoneNotices(
        &self,
        Context: &SessionContext,
        Turn: u64,
        Replay: bool,
    ) -> Result<Vec<Message>> {
        let Key = (Context.SessionId.clone(), Context.RunId.clone());
        let Some(Batch) = self
            .PhoneChanges
            .Runs()
            .get_mut(&Key)
            .map(|Inbox| Inbox.Batch(Turn, Replay))
        else {
            return Ok(Vec::new());
        };
        // Do not hold the inbox lock over storage access. Check the current grant even
        // when the handoff arrived while approval or another tool was pending.
        let mut Allowed = BTreeMap::new();
        let mut Messages = Vec::new();
        for Change in Batch {
            if !Allowed.contains_key(&Change.Tool) {
                let Phones = self
                    .AuthorizedPhones(Context, &Change.Tool, Interest::CheckOnly, false, None)
                    .await?;
                Allowed.insert(Change.Tool.clone(), Phones);
            }
            if !Allowed[&Change.Tool].iter().any(|(_, P, R, _)| {
                P.PhoneId == Change.Phone
                    && (match *R {
                        Some(Explicit) => Explicit,
                        // The first binding revision is one.
                        None => 1,
                    }) == Change.Revision
            }) {
                continue;
            }
            let mut Notice = ArmillaryServerPorts::TextMessage(
                "User",
                format!(
                    "Armillary runtime notice (mobile terminal {}, {:?}). {}",
                    Change.Phone,
                    Change.State,
                    Change.State.Instruction()
                ),
            );
            Notice.Id = format!("mobile:{}:{Turn}:{}", Context.RunId, Change.Phone);
            Messages.push(Notice);
        }
        Ok(Messages)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn InboxFor(Owner: &str) -> Inbox {
        let mut Inbox = Inbox::default();
        Inbox.Phones.insert(
            "phone".into(),
            Watch {
                Owner: Owner.into(),
                Revision: 3,
                Tool: "PhoneObserve".into(),
                State: State::Released,
                Pending: false,
            },
        );
        Inbox
    }

    #[test]
    fn HandoffNoticesAreScopedCoalescedAndStableWithinATurn() {
        let Signals = Changes::default();
        let Key = ("session".into(), "run".into());
        let Other = ("other".into(), "run".into());
        Signals.Runs().insert(Key.clone(), InboxFor("owner"));
        Signals.Runs().insert(Other.clone(), InboxFor("other"));
        let Batch = |Turn, Replay| Signals.Runs().get_mut(&Key).unwrap().Batch(Turn, Replay);
        Signals.Confirmed("owner", "other", "Human");
        Signals.Confirmed("owner", "phone", "Ready");
        assert!(Batch(0, false).is_empty());
        Signals.Confirmed("owner", "phone", "Human");
        assert!(Batch(0, true).is_empty());
        assert_eq!(Batch(1, false)[0].State, State::Human);
        Signals.Confirmed("owner", "phone", "Human");
        assert!(Batch(2, false).is_empty());
        Signals.Confirmed("owner", "phone", "Returned");
        Signals.Confirmed("owner", "phone", "Ready");
        assert_eq!(Batch(3, false)[0].State, State::Released);
        Signals.Confirmed("owner", "phone", "Paused");
        assert_eq!(Batch(3, true)[0].State, State::Released);
        assert_eq!(Batch(4, false)[0].State, State::Paused);
        Signals.Confirmed("owner", "phone", "Human");
        Signals.Confirmed("owner", "phone", "Returned");
        assert_eq!(Batch(5, false)[0].State, State::Released);
        assert!(Batch(6, false).is_empty());
        assert!(
            Signals
                .Runs()
                .get_mut(&Other)
                .unwrap()
                .Batch(6, false)
                .is_empty()
        );
        Signals.End("session", "run");
        assert!(!Signals.Runs().contains_key(&Key));
    }
}
