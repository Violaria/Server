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
    fn key(&self) -> String;
    /// Holds the workspace for a Job without waiting. A recovered Job's own
    /// process already holds the cross-process lease, so it is not checked.
    fn tryHold(
        &self,
        recovering: bool,
    ) -> Result<std::result::Result<WorkspaceHold, WorkspaceBusy>>;
}

#[derive(Clone, Copy)]
pub struct Limits {
    total: usize,
    perSession: usize,
    perPrincipal: usize,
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
            return Err(Fault::new(
                "job.config",
                format!(
                    "Jobs require concurrency 1..{ConcurrentJobs}, Session capacity 1..{ActiveJobsPerSession} and running quotas within the concurrency"
                ),
            ));
        }
        Ok(Self {
            total: Total,
            perSession: RunningPerSession.unwrap_or(Total),
            perPrincipal: RunningPerPrincipal.unwrap_or(Total),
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
    fn key(&self) -> Option<String> {
        self.Workspace.as_ref().map(|gate| gate.key())
    }
}

#[derive(Clone, Copy, Default)]
struct Usage {
    running: usize,
    /// Logical time of the last admission; 0 means never admitted.
    lastGrant: u64,
}

struct Waiter {
    Job: String,
    Session: String,
    Principal: Option<String>,
    Workspace: Option<String>,
    /// Set when its own attempt found the workspace held outside the Jobs;
    /// other waiters then pass it until it retries.
    blocked: Option<WorkspaceBusy>,
}

struct Holder {
    Job: String,
    Session: String,
}

#[derive(Default)]
struct State {
    running: usize,
    sessions: HashMap<String, Usage>,
    principals: HashMap<Option<String>, Usage>,
    holders: HashMap<String, Holder>,
    waiters: BTreeMap<u64, Waiter>,
    nextWaiter: u64,
    clock: u64,
}
/// A Session or Principal without an entry has no running Job and was never
/// admitted, which is what `Usage::default()` states.
fn usage<K: std::hash::Hash + Eq>(map: &HashMap<K, Usage>, key: &K) -> Usage {
    match map.get(key) {
        Some(usage) => *usage,
        None => Usage::default(),
    }
}
impl State {
    fn Session(&self, key: &String) -> Usage {
        usage(&self.sessions, key)
    }
    fn Principal(&self, key: &Option<String>) -> Usage {
        usage(&self.principals, key)
    }
    fn admit(
        &mut self,
        Job: &str,
        Session: &str,
        Principal: &Option<String>,
        Workspace: Option<&String>,
    ) {
        self.clock += 1;
        self.running += 1;
        for usage in [
            self.sessions.entry(Session.into()).or_default(),
            self.principals.entry(Principal.clone()).or_default(),
        ] {
            usage.running += 1;
            usage.lastGrant = self.clock;
        }
        if let Some(key) = Workspace {
            self.holders.insert(
                key.clone(),
                Holder {
                    Job: Job.into(),
                    Session: Session.into(),
                },
            );
        }
    }
    fn release(
        &mut self,
        Job: &str,
        Session: &str,
        Principal: &Option<String>,
        Workspace: Option<&String>,
    ) {
        self.running -= 1;
        if let Some(usage) = self.sessions.get_mut(Session) {
            usage.running -= 1;
        }
        if let Some(usage) = self.principals.get_mut(Principal) {
            usage.running -= 1;
        }
        if let Some(key) = Workspace
            && self
                .holders
                .get(key)
                .is_some_and(|Holder| Holder.Job == Job)
        {
            self.holders.remove(key);
        }
    }
}

pub struct Admission {
    limits: Limits,
    state: Mutex<State>,
    changes: watch::Sender<u64>,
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
    fn from(busy: WorkspaceBusy) -> Self {
        Self {
            WaitingFor: JobAdmissionWait::Workspace,
            Holder: Some(match busy {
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
    request: Request,
    admission: Arc<Admission>,
    id: u64,
}
impl Ticket {
    pub fn Attempt(&self) -> Result<Decision> {
        self.admission.attempt(self, &self.request)
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        self.admission
            .update(|state| state.waiters.remove(&self.id).is_some());
    }
}

/// What a running Job holds; dropping it releases the slot, quotas and workspace.
pub struct Grant {
    admission: Arc<Admission>,
    Job: String,
    Session: String,
    Principal: Option<String>,
    Workspace: Option<String>,
    _hold: Option<WorkspaceHold>,
}
impl Drop for Grant {
    fn drop(&mut self) {
        self.admission.update(|state| {
            state.release(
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
    pub fn New(limits: Limits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            state: Mutex::new(State::default()),
            changes: watch::channel(0).0,
        })
    }
    /// Changes whenever a Job is queued, admitted, released or leaves the queue.
    pub fn Subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        // Absorption point: every change completes its counts before anything
        // can panic, so the state a panicking holder leaves is consistent.
        match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
    fn update(&self, change: impl FnOnce(&mut State) -> bool) {
        let changed = {
            let mut state = self.lock();
            change(&mut state)
        };
        if changed {
            self.changes
                .send_modify(|count| *count = count.wrapping_add(1));
        }
    }
    pub fn Enqueue(self: &Arc<Self>, request: &Request) -> Ticket {
        let mut id = 0;
        self.update(|state| {
            state.nextWaiter += 1;
            id = state.nextWaiter;
            state.waiters.insert(
                id,
                Waiter {
                    Job: request.Job.clone(),
                    Session: request.Session.clone(),
                    Principal: request.Principal.clone(),
                    Workspace: request.key(),
                    blocked: None,
                },
            );
            true
        });
        Ticket {
            request: request.clone(),
            admission: self.clone(),
            id,
        }
    }
    /// A recovered Job is already running: it is admitted before any queued
    /// Job and regardless of capacity and quotas, which it then counts towards.
    /// None while a foreground tool holds its workspace.
    pub fn Recover(self: &Arc<Self>, request: &Request) -> Result<Option<Grant>> {
        let hold = match &request.Workspace {
            Some(gate) => match gate.tryHold(true)? {
                Ok(hold) => Some(hold),
                Err(_) => return Ok(None),
            },
            None => None,
        };
        let Workspace = request.key();
        self.update(|state| {
            state.admit(
                &request.Job,
                &request.Session,
                &request.Principal,
                Workspace.as_ref(),
            );
            true
        });
        Ok(Some(self.grant(request, Workspace, hold)))
    }
    fn grant(
        self: &Arc<Self>,
        request: &Request,
        Workspace: Option<String>,
        hold: Option<WorkspaceHold>,
    ) -> Grant {
        Grant {
            admission: self.clone(),
            Job: request.Job.clone(),
            Session: request.Session.clone(),
            Principal: request.Principal.clone(),
            Workspace,
            _hold: hold,
        }
    }
    fn attempt(self: &Arc<Self>, ticket: &Ticket, request: &Request) -> Result<Decision> {
        let mut state = self.lock();
        let Some(waiter) = state.waiters.get_mut(&ticket.id) else {
            return Err(Fault::new(
                "job.admission",
                "Admission ticket is no longer queued",
            ));
        };
        // Judged afresh; others learn of a change only, so a waiter that is
        // still blocked does not wake everyone, itself included, again.
        let previous = waiter.blocked.take();
        if !self.admits(&state, ticket.id) {
            let wait = self.reason(&state, ticket.id);
            return Ok(Decision::Waiting(wait));
        }
        let Workspace = request.key();
        let hold = match &request.Workspace {
            Some(gate) => match gate.tryHold(false)? {
                Ok(hold) => Some(hold),
                Err(busy) => {
                    if let Some(waiter) = state.waiters.get_mut(&ticket.id) {
                        waiter.blocked = Some(busy);
                    }
                    drop(state);
                    // Others may now be admissible in its place.
                    if previous != Some(busy) {
                        self.update(|_| true);
                    }
                    return Ok(Decision::Waiting(busy.into()));
                }
            },
            None => None,
        };
        state.waiters.remove(&ticket.id);
        state.admit(
            &request.Job,
            &request.Session,
            &request.Principal,
            Workspace.as_ref(),
        );
        drop(state);
        self.changes
            .send_modify(|count| *count = count.wrapping_add(1));
        Ok(Decision::Granted(self.grant(request, Workspace, hold)))
    }
    /// Whether the current state admits `asking` now. Capacity is handed out
    /// greedily in fairness order, each earlier pick assumed admitted, so a
    /// waiter is admitted only when no better waiter needs what it would take.
    fn admits(&self, real: &State, asking: u64) -> bool {
        let mut running = real.running;
        let mut sessions = real.sessions.clone();
        let mut principals = real.principals.clone();
        let mut held: Vec<&String> = real.holders.keys().collect();
        let mut clock = real.clock;
        let mut chosen: Vec<u64> = vec![];
        while running < self.limits.total {
            let quota = |waiter: &Waiter| {
                usage(&sessions, &waiter.Session).running < self.limits.perSession
                    && usage(&principals, &waiter.Principal).running < self.limits.perPrincipal
            };
            let admissible = |id: u64, waiter: &Waiter| {
                !chosen.contains(&id) && waiter.blocked.is_none() && quota(waiter)
            };
            let pick = real
                .waiters
                .iter()
                .filter(|(id, waiter)| admissible(**id, waiter))
                .filter(|(id, waiter)| match &waiter.Workspace {
                    None => true,
                    // Earlier waiters for this workspace that could run go first.
                    Some(key) => {
                        !held.contains(&key)
                            && !real.waiters.range(..**id).any(|(other, earlier)| {
                                earlier.Workspace.as_ref() == Some(key)
                                    && admissible(*other, earlier)
                            })
                    }
                })
                .min_by_key(|(id, waiter)| {
                    let Principal = usage(&principals, &waiter.Principal);
                    let Session = usage(&sessions, &waiter.Session);
                    (
                        Principal.running,
                        Principal.lastGrant,
                        Session.running,
                        Session.lastGrant,
                        **id,
                    )
                })
                .map(|(id, waiter)| (*id, waiter));
            let Some((id, waiter)) = pick else {
                return false;
            };
            if id == asking {
                return true;
            }
            clock += 1;
            running += 1;
            for usage in [
                sessions.entry(waiter.Session.clone()).or_default(),
                principals.entry(waiter.Principal.clone()).or_default(),
            ] {
                usage.running += 1;
                usage.lastGrant = clock;
            }
            if let Some(key) = &waiter.Workspace {
                held.push(key);
            }
            chosen.push(id);
        }
        false
    }
    fn reason(&self, state: &State, id: u64) -> Wait {
        let waiter = &state.waiters[&id];
        let wait = |WaitingFor| Wait {
            WaitingFor,
            Holder: None,
            HolderJobId: None,
            Retry: false,
        };
        let byHolder = |Job: &str, Session: &str| {
            let same = Session == waiter.Session;
            Wait {
                WaitingFor: JobAdmissionWait::Workspace,
                Holder: Some(if same {
                    JobAdmissionHolder::Job
                } else {
                    JobAdmissionHolder::OtherSession
                }),
                HolderJobId: same.then(|| Job.to_string()),
                Retry: false,
            }
        };
        if let Some(key) = &waiter.Workspace {
            if let Some(Holder) = state.holders.get(key) {
                return byHolder(&Holder.Job, &Holder.Session);
            }
            // An earlier waiter goes first only if it could run (see `admits`).
            let quota = |other: &Waiter| {
                state.Session(&other.Session).running < self.limits.perSession
                    && state.Principal(&other.Principal).running < self.limits.perPrincipal
            };
            if let Some((_, earlier)) = state.waiters.range(..id).find(|(_, earlier)| {
                earlier.Workspace.as_ref() == Some(key)
                    && (earlier.blocked.is_some() || quota(earlier))
            }) {
                return match earlier.blocked {
                    Some(busy) => busy.into(),
                    None => byHolder(&earlier.Job, &earlier.Session),
                };
            }
        }
        if state.Session(&waiter.Session).running >= self.limits.perSession {
            return wait(JobAdmissionWait::SessionQuota);
        }
        if state.Principal(&waiter.Principal).running >= self.limits.perPrincipal {
            return wait(JobAdmissionWait::PrincipalQuota);
        }
        wait(JobAdmissionWait::HostCapacity)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use std::sync::atomic::{AtomicU8, Ordering};

    /// A workspace whose outside holder the test sets: 0 free, 1 a Run, 2 another process.
    struct Gate(String, AtomicU8);
    impl WorkspaceGate for Gate {
        fn key(&self) -> String {
            self.0.clone()
        }
        fn tryHold(&self, _: bool) -> Result<std::result::Result<WorkspaceHold, WorkspaceBusy>> {
            Ok(match self.1.load(Ordering::SeqCst) {
                0 => Ok(Box::new(())),
                1 => Err(WorkspaceBusy::Run),
                _ => Err(WorkspaceBusy::External),
            })
        }
    }
    fn gate(key: &str) -> Arc<Gate> {
        Arc::new(Gate(key.into(), AtomicU8::new(0)))
    }
    fn request(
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
            Workspace: Workspace.map(|gate| gate.clone() as Arc<dyn WorkspaceGate>),
        }
    }
    fn limits(total: usize, perSession: usize, perPrincipal: usize) -> Arc<Admission> {
        Admission::New(Limits {
            total,
            perSession,
            perPrincipal,
        })
    }
    fn granted(ticket: &Ticket) -> Option<Grant> {
        match ticket.Attempt().unwrap() {
            Decision::Granted(grant) => Some(grant),
            Decision::Waiting(_) => None,
        }
    }
    fn waiting(ticket: &Ticket) -> Wait {
        match ticket.Attempt().unwrap() {
            Decision::Granted(_) => panic!("{} was admitted", ticket.request.Job),
            Decision::Waiting(wait) => wait,
        }
    }

    #[test]
    fn TicketKeepsTheOriginallyQueuedWorkspace() {
        let admission = limits(1, 1, 1);
        let original = gate("original");
        original.1.store(2, Ordering::SeqCst);
        let mut requested = request("1", "s", "p", Some(&original));
        let ticket = admission.Enqueue(&requested);
        requested.Workspace = Some(gate("other"));
        let other = admission.Enqueue(&requested);
        assert_eq!(waiting(&ticket).WaitingFor, JobAdmissionWait::Workspace);
        assert!(granted(&other).is_some());
    }

    #[test]
    fn JobQuotasUseTheConfiguredTotalAndRejectOutOfRangeValues() {
        let limits = Limits::FromConfig(3, 5, None, Some(2)).unwrap();
        assert_eq!(
            (limits.total, limits.perSession, limits.perPrincipal),
            (3, 3, 2)
        );
        for (total, active, quota) in [(0, 1, None), (17, 1, None), (2, 65, None), (2, 1, Some(3))]
        {
            assert!(Limits::FromConfig(total, active, quota, None).is_err());
        }
    }

    #[test]
    fn jobsForABusyWorkspaceHoldNoSlotAndKeepTheirOrder() {
        let admission = limits(2, 2, 2);
        let (a, b) = (gate("a"), gate("b"));
        let first = request("1", "s", "p", Some(&a));
        let ticket = admission.Enqueue(&first);
        let running = granted(&ticket).unwrap();
        let (second, third) = (
            request("2", "s", "p", Some(&a)),
            request("3", "t", "q", Some(&a)),
        );
        let (secondTicket, thirdTicket) = (admission.Enqueue(&second), admission.Enqueue(&third));
        let wait = waiting(&secondTicket);
        assert_eq!(wait.WaitingFor, JobAdmissionWait::Workspace);
        assert_eq!(wait.Holder, Some(JobAdmissionHolder::Job));
        assert_eq!(wait.HolderJobId.as_deref(), Some("1"));
        // Another Session's holder or earlier waiter is never named.
        let wait = waiting(&thirdTicket);
        assert_eq!(wait.Holder, Some(JobAdmissionHolder::OtherSession));
        assert_eq!(wait.HolderJobId, None);
        // The waiters take no slot: a Job for another workspace starts.
        let other = request("4", "t", "q", Some(&b));
        let otherTicket = admission.Enqueue(&other);
        let _other = granted(&otherTicket).unwrap();
        drop(running);
        // Submission order within the workspace, whatever the fairness order says.
        assert!(granted(&thirdTicket).is_none());
        let _second = granted(&secondTicket).unwrap();
    }

    #[test]
    fn aSingleSlotRotatesBetweenSessionsBeforeAge() {
        let admission = limits(1, 4, 4);
        let flood: Vec<Request> = (0..4)
            .map(|n| request(&format!("s1-{n}"), "s1", "", None))
            .collect();
        let tickets: Vec<Ticket> = flood
            .iter()
            .map(|request| admission.Enqueue(request))
            .collect();
        let first = granted(&tickets[0]).unwrap();
        let late = request("s2-0", "s2", "", None);
        let lateTicket = admission.Enqueue(&late);
        assert_eq!(
            waiting(&lateTicket).WaitingFor,
            JobAdmissionWait::HostCapacity
        );
        drop(first);
        // s1 was admitted last; s2 never was, so it goes first despite its age.
        assert!(granted(&tickets[1]).is_none());
        let second = granted(&lateTicket).unwrap();
        drop(second);
        let _third = granted(&tickets[1]).unwrap();
    }

    #[test]
    fn quotasLimitRunningJobsAndAreReportedInOrder() {
        let admission = limits(4, 1, 2);
        let one = request("1", "s1", "p", None);
        let ticket = admission.Enqueue(&one);
        let _one = granted(&ticket).unwrap();
        let sameSession = request("2", "s1", "p", None);
        let sameTicket = admission.Enqueue(&sameSession);
        assert_eq!(
            waiting(&sameTicket).WaitingFor,
            JobAdmissionWait::SessionQuota
        );
        let otherSession = request("3", "s2", "p", None);
        let otherTicket = admission.Enqueue(&otherSession);
        let _three = granted(&otherTicket).unwrap();
        let third = request("4", "s3", "p", None);
        let thirdTicket = admission.Enqueue(&third);
        assert_eq!(
            waiting(&thirdTicket).WaitingFor,
            JobAdmissionWait::PrincipalQuota
        );
        // Another Principal still gets the free slot.
        let stranger = request("5", "s4", "q", None);
        let strangerTicket = admission.Enqueue(&stranger);
        assert!(granted(&strangerTicket).is_some());
    }

    #[test]
    fn aWorkspaceHeldOutsideTheJobsIsRetriedWithoutBlockingOthers() {
        let admission = limits(1, 1, 1);
        let (a, b) = (gate("a"), gate("b"));
        a.1.store(2, Ordering::SeqCst);
        let blocked = request("1", "s1", "", Some(&a));
        let blockedTicket = admission.Enqueue(&blocked);
        let wait = waiting(&blockedTicket);
        assert_eq!(
            (wait.WaitingFor, wait.Holder, wait.Retry),
            (
                JobAdmissionWait::Workspace,
                Some(JobAdmissionHolder::External),
                true
            )
        );
        let free = request("2", "s2", "q", Some(&b));
        let freeTicket = admission.Enqueue(&free);
        let running = granted(&freeTicket).unwrap();
        a.1.store(1, Ordering::SeqCst);
        assert_eq!(
            waiting(&blockedTicket).WaitingFor,
            JobAdmissionWait::HostCapacity
        );
        drop(running);
        assert_eq!(
            waiting(&blockedTicket).Holder,
            Some(JobAdmissionHolder::Run)
        );
        a.1.store(0, Ordering::SeqCst);
        assert!(granted(&blockedTicket).is_some());
    }

    #[test]
    fn recoveredJobsCountTowardsLimitsAndHoldTheirWorkspace() {
        let admission = limits(1, 1, 1);
        let a = gate("a");
        let recovered = admission
            .Recover(&request("1", "s1", "", Some(&a)))
            .unwrap()
            .unwrap();
        let queued = request("2", "s2", "", Some(&a));
        let ticket = admission.Enqueue(&queued);
        assert_eq!(waiting(&ticket).WaitingFor, JobAdmissionWait::Workspace);
        drop(recovered);
        assert!(granted(&ticket).is_some());
        // A cancelled waiter leaves the queue with its ticket.
        let cancelled = admission.Enqueue(&request("3", "s3", "", Some(&a)));
        drop(cancelled);
        assert!(admission.state.lock().unwrap().waiters.is_empty());
    }
}
