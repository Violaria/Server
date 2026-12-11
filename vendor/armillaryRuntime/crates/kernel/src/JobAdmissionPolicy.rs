//! Admission of queued Jobs: one decision covers the Host slot, the Session and
//! Principal running quotas and the workspace a Job changes, so a waiting Job
//! holds nothing. Jobs for one workspace start in submission order; otherwise
//! the Principal, then the Session, with the fewest running Jobs and the oldest
//! last admission goes first, then the oldest Job.
use crate::{Fault, Result};
use ArmillaryProtocol::{JobAdmissionHolder, JobAdmissionWait};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

/// Why a workspace cannot be held for a Job right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceBusy {
    /// A foreground tool of a Run in this Host holds or awaits it.
    Run,
    /// Another process holds its cross-process lease.
    External,
}
/// Held for a running Job; dropping it releases the workspace.
pub type WorkspaceHold = Box<dyn Send + Sync>;
/// The workspace a Job changes, as its executor exposes it to the scheduler.
pub trait WorkspaceGate: Send + Sync {
    /// One key per directory, so Jobs for one directory queue together.
    fn Key(&self) -> String;
    /// Holds the workspace for a Job without waiting. A recovered Job's own
    /// process already holds the cross-process lease, so it is not checked.
    fn TryHold(
        &self,
        Recovering: bool,
    ) -> Result<std::result::Result<WorkspaceHold, WorkspaceBusy>>;
}

#[derive(Clone, Copy)]
pub struct Limits {
    Total: usize,
    PerSession: usize,
    PerPrincipal: usize,
}

impl Limits {
    pub fn FromConfig(
        Total: usize,
        ActivePerSession: u64,
        RunningPerSession: Option<usize>,
        RunningPerPrincipal: Option<usize>,
    ) -> Result<Self> {
        use crate::Limits::{ActiveJobsPerSession, ConcurrentJobs};
        if !(1..=ConcurrentJobs).contains(&Total)
            || !(1..=ActiveJobsPerSession).contains(&ActivePerSession)
            || [RunningPerSession, RunningPerPrincipal]
                .into_iter()
                .flatten()
                .any(|Quota| !(1..=Total).contains(&Quota))
        {
            return Err(Fault::New(
                "Job.Config",
                format!(
                    "Jobs require concurrency 1..{ConcurrentJobs}, Session capacity 1..{ActiveJobsPerSession} and running quotas within the concurrency"
                ),
            ));
        }
        Ok(Self {
            Total: Total,
            PerSession: RunningPerSession.unwrap_or(Total),
            PerPrincipal: RunningPerPrincipal.unwrap_or(Total),
        })
    }
}
#[derive(Clone)]
pub struct Request {
    pub Job: String,
    pub Session: String,
    /// None for Sessions of the embedded Host, which share one owner.
    pub Principal: Option<String>,
    pub Workspace: Option<Arc<dyn WorkspaceGate>>,
}
impl Request {
    fn Key(&self) -> Option<String> {
        self.Workspace.as_ref().map(|Gate| Gate.Key())
    }
}

#[derive(Clone, Copy, Default)]
struct Usage {
    Running: usize,
    /// Logical time of the last admission; 0 means never admitted.
    LastGrant: u64,
}

struct Waiter {
    Job: String,
    Session: String,
    Principal: Option<String>,
    Workspace: Option<String>,
    /// Set when its own attempt found the workspace held outside the Jobs;
    /// other waiters then pass it until it retries.
    Blocked: Option<WorkspaceBusy>,
}

struct Holder {
    Job: String,
    Session: String,
}

#[derive(Default)]
struct State {
    Running: usize,
    Sessions: HashMap<String, Usage>,
    Principals: HashMap<Option<String>, Usage>,
    Holders: HashMap<String, Holder>,
    Waiters: BTreeMap<u64, Waiter>,
    NextWaiter: u64,
    Clock: u64,
}
/// A Session or Principal without an entry has no running Job and was never
/// admitted, which is what `Usage::Default()` states.
fn Usage<K: std::hash::Hash + Eq>(Map: &HashMap<K, Usage>, Key: &K) -> Usage {
    match Map.get(Key) {
        Some(Usage) => *Usage,
        None => Usage::default(),
    }
}
impl State {
    fn Session(&self, Key: &String) -> Usage {
        Usage(&self.Sessions, Key)
    }
    fn Principal(&self, Key: &Option<String>) -> Usage {
        Usage(&self.Principals, Key)
    }
    fn Admit(
        &mut self,
        Job: &str,
        Session: &str,
        Principal: &Option<String>,
        Workspace: Option<&String>,
    ) {
        self.Clock += 1;
        self.Running += 1;
        for Usage in [
            self.Sessions.entry(Session.into()).or_default(),
            self.Principals.entry(Principal.clone()).or_default(),
        ] {
            Usage.Running += 1;
            Usage.LastGrant = self.Clock;
        }
        if let Some(Key) = Workspace {
            self.Holders.insert(
                Key.clone(),
                Holder {
                    Job: Job.into(),
                    Session: Session.into(),
                },
            );
        }
    }
    fn Release(
        &mut self,
        Job: &str,
        Session: &str,
        Principal: &Option<String>,
        Workspace: Option<&String>,
    ) {
        self.Running -= 1;
        if let Some(Usage) = self.Sessions.get_mut(Session) {
            Usage.Running -= 1;
        }
        if let Some(Usage) = self.Principals.get_mut(Principal) {
            Usage.Running -= 1;
        }
        if let Some(Key) = Workspace
            && self
                .Holders
                .get(Key)
                .is_some_and(|Holder| Holder.Job == Job)
        {
            self.Holders.remove(Key);
        }
    }
}

pub struct Admission {
    Limits: Limits,
    State: Mutex<State>,
    Changes: watch::Sender<u64>,
}

/// Why a Job still waits, and whether only a retry can tell it otherwise
/// (the workspace is held outside the Jobs this Host tracks).
pub struct Wait {
    pub WaitingFor: JobAdmissionWait,
    pub Holder: Option<JobAdmissionHolder>,
    pub HolderJobId: Option<String>,
    pub Retry: bool,
}

impl Wait {
    pub fn Capacity() -> Self {
        Self {
            WaitingFor: JobAdmissionWait::HostCapacity,
            Holder: None,
            HolderJobId: None,
            Retry: false,
        }
    }
}

impl From<WorkspaceBusy> for Wait {
    /// Held outside the Jobs of this Host: only a retry can tell when it is free.
    fn from(Busy: WorkspaceBusy) -> Self {
        Self {
            WaitingFor: JobAdmissionWait::Workspace,
            Holder: Some(match Busy {
                WorkspaceBusy::Run => JobAdmissionHolder::Run,
                WorkspaceBusy::External => JobAdmissionHolder::External,
            }),
            HolderJobId: None,
            Retry: true,
        }
    }
}

pub enum Decision {
    Granted(Grant),
    Waiting(Wait),
}

/// A queued Job's place; dropping it leaves the queue.
pub struct Ticket {
    Request: Request,
    Admission: Arc<Admission>,
    Id: u64,
}
impl Ticket {
    pub fn Attempt(&self) -> Result<Decision> {
        self.Admission.Attempt(self, &self.Request)
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        self.Admission
            .Update(|State| State.Waiters.remove(&self.Id).is_some());
    }
}

/// What a running Job holds; dropping it releases the slot, quotas and workspace.
pub struct Grant {
    Admission: Arc<Admission>,
    Job: String,
    Session: String,
    Principal: Option<String>,
    Workspace: Option<String>,
    _Hold: Option<WorkspaceHold>,
}
impl Drop for Grant {
    fn drop(&mut self) {
        self.Admission.Update(|State| {
            State.Release(
                &self.Job,
                &self.Session,
                &self.Principal,
                self.Workspace.as_ref(),
            );
            true
        });
    }
}

impl Admission {
    pub fn New(Limits: Limits) -> Arc<Self> {
        Arc::new(Self {
            Limits,
            State: Mutex::new(State::default()),
            Changes: watch::channel(0).0,
        })
    }
    /// Changes whenever a Job is queued, admitted, released or leaves the queue.
    pub fn Subscribe(&self) -> watch::Receiver<u64> {
        self.Changes.subscribe()
    }
    fn Lock(&self) -> std::sync::MutexGuard<'_, State> {
        // Absorption point: every change completes its counts before anything
        // can panic, so the state a panicking holder leaves is consistent.
        match self.State.lock() {
            Ok(State) => State,
            Err(Poisoned) => Poisoned.into_inner(),
        }
    }
    fn Update(&self, Change: impl FnOnce(&mut State) -> bool) {
        let Changed = {
            let mut State = self.Lock();
            Change(&mut State)
        };
        if Changed {
            self.Changes
                .send_modify(|Count| *Count = Count.wrapping_add(1));
        }
    }
    pub fn Enqueue(self: &Arc<Self>, Request: &Request) -> Ticket {
        let mut Id = 0;
        self.Update(|State| {
            State.NextWaiter += 1;
            Id = State.NextWaiter;
            State.Waiters.insert(
                Id,
                Waiter {
                    Job: Request.Job.clone(),
                    Session: Request.Session.clone(),
                    Principal: Request.Principal.clone(),
                    Workspace: Request.Key(),
                    Blocked: None,
                },
            );
            true
        });
        Ticket {
            Request: Request.clone(),
            Admission: self.clone(),
            Id,
        }
    }
    /// A recovered Job is already running: it is admitted before any queued
    /// Job and regardless of capacity and quotas, which it then counts towards.
    /// None while a foreground tool holds its workspace.
    pub fn Recover(self: &Arc<Self>, Request: &Request) -> Result<Option<Grant>> {
        let Hold = match &Request.Workspace {
            Some(Gate) => match Gate.TryHold(true)? {
                Ok(Hold) => Some(Hold),
                Err(_) => return Ok(None),
            },
            None => None,
        };
        let Workspace = Request.Key();
        self.Update(|State| {
            State.Admit(
                &Request.Job,
                &Request.Session,
                &Request.Principal,
                Workspace.as_ref(),
            );
            true
        });
        Ok(Some(self.Grant(Request, Workspace, Hold)))
    }
    fn Grant(
        self: &Arc<Self>,
        Request: &Request,
        Workspace: Option<String>,
        Hold: Option<WorkspaceHold>,
    ) -> Grant {
        Grant {
            Admission: self.clone(),
            Job: Request.Job.clone(),
            Session: Request.Session.clone(),
            Principal: Request.Principal.clone(),
            Workspace,
            _Hold: Hold,
        }
    }
    fn Attempt(self: &Arc<Self>, Ticket: &Ticket, Request: &Request) -> Result<Decision> {
        let mut State = self.Lock();
        let Some(Waiter) = State.Waiters.get_mut(&Ticket.Id) else {
            return Err(Fault::New(
                "Job.Admission",
                "Admission ticket is no longer queued",
            ));
        };
        // Judged afresh; others learn of a change only, so a waiter that is
        // still blocked does not wake everyone, itself included, again.
        let Previous = Waiter.Blocked.take();
        if !self.Admits(&State, Ticket.Id) {
            let Wait = self.Reason(&State, Ticket.Id);
            return Ok(Decision::Waiting(Wait));
        }
        let Workspace = Request.Key();
        let Hold = match &Request.Workspace {
            Some(Gate) => match Gate.TryHold(false)? {
                Ok(Hold) => Some(Hold),
                Err(Busy) => {
                    if let Some(Waiter) = State.Waiters.get_mut(&Ticket.Id) {
                        Waiter.Blocked = Some(Busy);
                    }
                    drop(State);
                    // Others may now be admissible in its place.
                    if Previous != Some(Busy) {
                        self.Update(|_| true);
                    }
                    return Ok(Decision::Waiting(Busy.into()));
                }
            },
            None => None,
        };
        State.Waiters.remove(&Ticket.Id);
        State.Admit(
            &Request.Job,
            &Request.Session,
            &Request.Principal,
            Workspace.as_ref(),
        );
        drop(State);
        self.Changes
            .send_modify(|Count| *Count = Count.wrapping_add(1));
        Ok(Decision::Granted(self.Grant(Request, Workspace, Hold)))
    }
    /// Whether the current state admits `asking` now. Capacity is handed out
    /// greedily in fairness order, each earlier pick assumed admitted, so a
    /// waiter is admitted only when no better waiter needs what it would take.
    fn Admits(&self, Real: &State, Asking: u64) -> bool {
        let mut Running = Real.Running;
        let mut Sessions = Real.Sessions.clone();
        let mut Principals = Real.Principals.clone();
        let mut Held: Vec<&String> = Real.Holders.keys().collect();
        let mut Clock = Real.Clock;
        let mut Chosen: Vec<u64> = vec![];
        while Running < self.Limits.Total {
            let Quota = |Waiter: &Waiter| {
                Usage(&Sessions, &Waiter.Session).Running < self.Limits.PerSession
                    && Usage(&Principals, &Waiter.Principal).Running < self.Limits.PerPrincipal
            };
            let Admissible = |Id: u64, Waiter: &Waiter| {
                !Chosen.contains(&Id) && Waiter.Blocked.is_none() && Quota(Waiter)
            };
            let Pick = Real
                .Waiters
                .iter()
                .filter(|(Id, Waiter)| Admissible(**Id, Waiter))
                .filter(|(Id, Waiter)| match &Waiter.Workspace {
                    None => true,
                    // Earlier waiters for this workspace that could run go first.
                    Some(Key) => {
                        !Held.contains(&Key)
                            && !Real.Waiters.range(..**Id).any(|(Other, Earlier)| {
                                Earlier.Workspace.as_ref() == Some(Key)
                                    && Admissible(*Other, Earlier)
                            })
                    }
                })
                .min_by_key(|(Id, Waiter)| {
                    let Principal = Usage(&Principals, &Waiter.Principal);
                    let Session = Usage(&Sessions, &Waiter.Session);
                    (
                        Principal.Running,
                        Principal.LastGrant,
                        Session.Running,
                        Session.LastGrant,
                        **Id,
                    )
                })
                .map(|(Id, Waiter)| (*Id, Waiter));
            let Some((Id, Waiter)) = Pick else {
                return false;
            };
            if Id == Asking {
                return true;
            }
            Clock += 1;
            Running += 1;
            for Usage in [
                Sessions.entry(Waiter.Session.clone()).or_default(),
                Principals.entry(Waiter.Principal.clone()).or_default(),
            ] {
                Usage.Running += 1;
                Usage.LastGrant = Clock;
            }
            if let Some(Key) = &Waiter.Workspace {
                Held.push(Key);
            }
            Chosen.push(Id);
        }
        false
    }
    fn Reason(&self, State: &State, Id: u64) -> Wait {
        let Waiter = &State.Waiters[&Id];
        let Wait = |WaitingFor| Wait {
            WaitingFor,
            Holder: None,
            HolderJobId: None,
            Retry: false,
        };
        let ByHolder = |Job: &str, Session: &str| {
            let Same = Session == Waiter.Session;
            Wait {
                WaitingFor: JobAdmissionWait::Workspace,
                Holder: Some(if Same {
                    JobAdmissionHolder::Job
                } else {
                    JobAdmissionHolder::OtherSession
                }),
                HolderJobId: Same.then(|| Job.to_string()),
                Retry: false,
            }
        };
        if let Some(Key) = &Waiter.Workspace {
            if let Some(Holder) = State.Holders.get(Key) {
                return ByHolder(&Holder.Job, &Holder.Session);
            }
            // An earlier waiter goes first only if it could run (see `Admits`).
            let Quota = |Other: &Waiter| {
                State.Session(&Other.Session).Running < self.Limits.PerSession
                    && State.Principal(&Other.Principal).Running < self.Limits.PerPrincipal
            };
            if let Some((_, Earlier)) = State.Waiters.range(..Id).find(|(_, Earlier)| {
                Earlier.Workspace.as_ref() == Some(Key)
                    && (Earlier.Blocked.is_some() || Quota(Earlier))
            }) {
                return match Earlier.Blocked {
                    Some(Busy) => Busy.into(),
                    None => ByHolder(&Earlier.Job, &Earlier.Session),
                };
            }
        }
        if State.Session(&Waiter.Session).Running >= self.Limits.PerSession {
            return Wait(JobAdmissionWait::SessionQuota);
        }
        if State.Principal(&Waiter.Principal).Running >= self.Limits.PerPrincipal {
            return Wait(JobAdmissionWait::PrincipalQuota);
        }
        Wait(JobAdmissionWait::HostCapacity)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use std::sync::atomic::{AtomicU8, Ordering};

    /// A workspace whose outside holder the test sets: 0 free, 1 a Run, 2 another process.
    struct Gate(String, AtomicU8);
    impl WorkspaceGate for Gate {
        fn Key(&self) -> String {
            self.0.clone()
        }
        fn TryHold(&self, _: bool) -> Result<std::result::Result<WorkspaceHold, WorkspaceBusy>> {
            Ok(match self.1.load(Ordering::SeqCst) {
                0 => Ok(Box::new(())),
                1 => Err(WorkspaceBusy::Run),
                _ => Err(WorkspaceBusy::External),
            })
        }
    }
    fn NewGate(Key: &str) -> Arc<Gate> {
        Arc::new(Gate(Key.into(), AtomicU8::new(0)))
    }
    fn Request(
        Job: &str,
        Session: &str,
        Principal: &str,
        Workspace: Option<&Arc<Gate>>,
    ) -> Request {
        Request {
            Job: Job.into(),
            Session: Session.into(),
            // An empty name stands for the embedded Host's owner.
            Principal: (!Principal.is_empty()).then(|| Principal.into()),
            Workspace: Workspace.map(|Gated| Gated.clone() as Arc<dyn WorkspaceGate>),
        }
    }
    fn Limits(Total: usize, PerSession: usize, PerPrincipal: usize) -> Arc<Admission> {
        Admission::New(Limits {
            Total,
            PerSession,
            PerPrincipal,
        })
    }
    fn Granted(Ticket: &Ticket) -> Option<Grant> {
        match Ticket.Attempt().unwrap() {
            Decision::Granted(Grant) => Some(Grant),
            Decision::Waiting(_) => None,
        }
    }
    fn Waiting(Ticket: &Ticket) -> Wait {
        match Ticket.Attempt().unwrap() {
            Decision::Granted(_) => panic!("{} was admitted", Ticket.Request.Job),
            Decision::Waiting(Wait) => Wait,
        }
    }

    #[test]
    fn TicketKeepsTheOriginallyQueuedWorkspace() {
        let Admission = Limits(1, 1, 1);
        let Original = NewGate("original");
        Original.1.store(2, Ordering::SeqCst);
        let mut Requested = Request("1", "s", "p", Some(&Original));
        let Ticket = Admission.Enqueue(&Requested);
        Requested.Workspace = Some(NewGate("other"));
        let Other = Admission.Enqueue(&Requested);
        assert_eq!(Waiting(&Ticket).WaitingFor, JobAdmissionWait::Workspace);
        assert!(Granted(&Other).is_some());
    }

    #[test]
    fn JobQuotasUseTheConfiguredTotalAndRejectOutOfRangeValues() {
        let Limits = Limits::FromConfig(3, 5, None, Some(2)).unwrap();
        assert_eq!(
            (Limits.Total, Limits.PerSession, Limits.PerPrincipal),
            (3, 3, 2)
        );
        for (Total, Active, Quota) in [(0, 1, None), (17, 1, None), (2, 65, None), (2, 1, Some(3))]
        {
            assert!(Limits::FromConfig(Total, Active, Quota, None).is_err());
        }
    }

    #[test]
    fn JobsForABusyWorkspaceHoldNoSlotAndKeepTheirOrder() {
        let Admission = Limits(2, 2, 2);
        let (A, B) = (NewGate("a"), NewGate("b"));
        let First = Request("1", "s", "p", Some(&A));
        let Ticket = Admission.Enqueue(&First);
        let Running = Granted(&Ticket).unwrap();
        let (Second, Third) = (
            Request("2", "s", "p", Some(&A)),
            Request("3", "t", "q", Some(&A)),
        );
        let (SecondTicket, ThirdTicket) = (Admission.Enqueue(&Second), Admission.Enqueue(&Third));
        let Wait = Waiting(&SecondTicket);
        assert_eq!(Wait.WaitingFor, JobAdmissionWait::Workspace);
        assert_eq!(Wait.Holder, Some(JobAdmissionHolder::Job));
        assert_eq!(Wait.HolderJobId.as_deref(), Some("1"));
        // Another Session's holder or earlier waiter is never named.
        let Wait = Waiting(&ThirdTicket);
        assert_eq!(Wait.Holder, Some(JobAdmissionHolder::OtherSession));
        assert_eq!(Wait.HolderJobId, None);
        // The waiters take no slot: a Job for another workspace starts.
        let Other = Request("4", "t", "q", Some(&B));
        let OtherTicket = Admission.Enqueue(&Other);
        let _Other = Granted(&OtherTicket).unwrap();
        drop(Running);
        // Submission order within the workspace, whatever the fairness order says.
        assert!(Granted(&ThirdTicket).is_none());
        let _Second = Granted(&SecondTicket).unwrap();
    }

    #[test]
    fn ASingleSlotRotatesBetweenSessionsBeforeAge() {
        let Admission = Limits(1, 4, 4);
        let Flood: Vec<Request> = (0..4)
            .map(|N| Request(&format!("s1-{N}"), "s1", "", None))
            .collect();
        let Tickets: Vec<Ticket> = Flood
            .iter()
            .map(|Request| Admission.Enqueue(Request))
            .collect();
        let First = Granted(&Tickets[0]).unwrap();
        let Late = Request("s2-0", "s2", "", None);
        let LateTicket = Admission.Enqueue(&Late);
        assert_eq!(
            Waiting(&LateTicket).WaitingFor,
            JobAdmissionWait::HostCapacity
        );
        drop(First);
        // s1 was admitted last; s2 never was, so it goes first despite its age.
        assert!(Granted(&Tickets[1]).is_none());
        let Second = Granted(&LateTicket).unwrap();
        drop(Second);
        let _Third = Granted(&Tickets[1]).unwrap();
    }

    #[test]
    fn QuotasLimitRunningJobsAndAreReportedInOrder() {
        let Admission = Limits(4, 1, 2);
        let One = Request("1", "s1", "p", None);
        let Ticket = Admission.Enqueue(&One);
        let _One = Granted(&Ticket).unwrap();
        let SameSession = Request("2", "s1", "p", None);
        let SameTicket = Admission.Enqueue(&SameSession);
        assert_eq!(
            Waiting(&SameTicket).WaitingFor,
            JobAdmissionWait::SessionQuota
        );
        let OtherSession = Request("3", "s2", "p", None);
        let OtherTicket = Admission.Enqueue(&OtherSession);
        let _Three = Granted(&OtherTicket).unwrap();
        let Third = Request("4", "s3", "p", None);
        let ThirdTicket = Admission.Enqueue(&Third);
        assert_eq!(
            Waiting(&ThirdTicket).WaitingFor,
            JobAdmissionWait::PrincipalQuota
        );
        // Another Principal still gets the free slot.
        let Stranger = Request("5", "s4", "q", None);
        let StrangerTicket = Admission.Enqueue(&Stranger);
        assert!(Granted(&StrangerTicket).is_some());
    }

    #[test]
    fn AWorkspaceHeldOutsideTheJobsIsRetriedWithoutBlockingOthers() {
        let Admission = Limits(1, 1, 1);
        let (A, B) = (NewGate("a"), NewGate("b"));
        A.1.store(2, Ordering::SeqCst);
        let Blocked = Request("1", "s1", "", Some(&A));
        let BlockedTicket = Admission.Enqueue(&Blocked);
        let Wait = Waiting(&BlockedTicket);
        assert_eq!(
            (Wait.WaitingFor, Wait.Holder, Wait.Retry),
            (
                JobAdmissionWait::Workspace,
                Some(JobAdmissionHolder::External),
                true
            )
        );
        let Free = Request("2", "s2", "q", Some(&B));
        let FreeTicket = Admission.Enqueue(&Free);
        let Running = Granted(&FreeTicket).unwrap();
        A.1.store(1, Ordering::SeqCst);
        assert_eq!(
            Waiting(&BlockedTicket).WaitingFor,
            JobAdmissionWait::HostCapacity
        );
        drop(Running);
        assert_eq!(
            Waiting(&BlockedTicket).Holder,
            Some(JobAdmissionHolder::Run)
        );
        A.1.store(0, Ordering::SeqCst);
        assert!(Granted(&BlockedTicket).is_some());
    }

    #[test]
    fn RecoveredJobsCountTowardsLimitsAndHoldTheirWorkspace() {
        let Admission = Limits(1, 1, 1);
        let A = NewGate("a");
        let Recovered = Admission
            .Recover(&Request("1", "s1", "", Some(&A)))
            .unwrap()
            .unwrap();
        let Queued = Request("2", "s2", "", Some(&A));
        let Ticket = Admission.Enqueue(&Queued);
        assert_eq!(Waiting(&Ticket).WaitingFor, JobAdmissionWait::Workspace);
        drop(Recovered);
        assert!(Granted(&Ticket).is_some());
        // A cancelled waiter leaves the queue with its ticket.
        let Cancelled = Admission.Enqueue(&Request("3", "s3", "", Some(&A)));
        drop(Cancelled);
        assert!(Admission.State.lock().unwrap().Waiters.is_empty());
    }
}
