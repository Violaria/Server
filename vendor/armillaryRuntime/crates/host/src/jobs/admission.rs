//! Admission of queued Jobs: one decision covers the Host slot, the Session and
//! Principal running quotas and the workspace a Job changes, so a waiting Job
//! holds nothing. Jobs for one workspace start in submission order; otherwise
//! the Principal, then the Session, with the fewest running Jobs and the oldest
//! last admission goes first, then the oldest Job.
use armillaryCore::{Result, WorkspaceBusy, WorkspaceGate, WorkspaceHold};
use armillaryProtocol::{JobAdmissionHolder, JobAdmissionWait};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[derive(Clone, Copy)]
pub(crate) struct Limits {
    pub total: usize,
    pub perSession: usize,
    pub perPrincipal: usize,
}

pub(crate) struct Request {
    pub job: String,
    pub session: String,
    /// None for Sessions of the embedded Host, which share one owner.
    pub principal: Option<String>,
    pub workspace: Option<Arc<dyn WorkspaceGate>>,
}
impl Request {
    fn key(&self) -> Option<String> {
        self.workspace.as_ref().map(|gate| gate.key())
    }
}

#[derive(Clone, Copy, Default)]
struct Usage {
    running: usize,
    /// Logical time of the last admission; 0 means never admitted.
    lastGrant: u64,
}

struct Waiter {
    job: String,
    session: String,
    principal: Option<String>,
    workspace: Option<String>,
    /// Set when its own attempt found the workspace held outside the Jobs;
    /// other waiters then pass it until it retries.
    blocked: Option<WorkspaceBusy>,
}

struct Holder {
    job: String,
    session: String,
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
    fn session(&self, key: &String) -> Usage {
        usage(&self.sessions, key)
    }
    fn principal(&self, key: &Option<String>) -> Usage {
        usage(&self.principals, key)
    }
    fn admit(
        &mut self,
        job: &str,
        session: &str,
        principal: &Option<String>,
        workspace: Option<&String>,
    ) {
        self.clock += 1;
        self.running += 1;
        for usage in [
            self.sessions.entry(session.into()).or_default(),
            self.principals.entry(principal.clone()).or_default(),
        ] {
            usage.running += 1;
            usage.lastGrant = self.clock;
        }
        if let Some(key) = workspace {
            self.holders.insert(
                key.clone(),
                Holder {
                    job: job.into(),
                    session: session.into(),
                },
            );
        }
    }
    fn release(
        &mut self,
        job: &str,
        session: &str,
        principal: &Option<String>,
        workspace: Option<&String>,
    ) {
        self.running -= 1;
        if let Some(usage) = self.sessions.get_mut(session) {
            usage.running -= 1;
        }
        if let Some(usage) = self.principals.get_mut(principal) {
            usage.running -= 1;
        }
        if let Some(key) = workspace
            && self
                .holders
                .get(key)
                .is_some_and(|holder| holder.job == job)
        {
            self.holders.remove(key);
        }
    }
}

pub(crate) struct Admission {
    limits: Limits,
    state: Mutex<State>,
    changes: watch::Sender<u64>,
}

/// Why a Job still waits, and whether only a retry can tell it otherwise
/// (the workspace is held outside the Jobs this Host tracks).
pub(crate) struct Wait {
    pub waitingFor: JobAdmissionWait,
    pub holder: Option<JobAdmissionHolder>,
    pub holderJobId: Option<String>,
    pub retry: bool,
}

impl From<WorkspaceBusy> for Wait {
    /// Held outside the Jobs of this Host: only a retry can tell when it is free.
    fn from(busy: WorkspaceBusy) -> Self {
        Self {
            waitingFor: JobAdmissionWait::Workspace,
            holder: Some(match busy {
                WorkspaceBusy::Run => JobAdmissionHolder::Run,
                WorkspaceBusy::External => JobAdmissionHolder::External,
            }),
            holderJobId: None,
            retry: true,
        }
    }
}

pub(crate) enum Decision {
    Granted(Grant),
    Waiting(Wait),
}

/// A queued Job's place; dropping it leaves the queue.
pub(crate) struct Ticket {
    admission: Arc<Admission>,
    id: u64,
}
impl Drop for Ticket {
    fn drop(&mut self) {
        self.admission
            .update(|state| state.waiters.remove(&self.id).is_some());
    }
}

/// What a running Job holds; dropping it releases the slot, quotas and workspace.
pub(crate) struct Grant {
    admission: Arc<Admission>,
    job: String,
    session: String,
    principal: Option<String>,
    workspace: Option<String>,
    _hold: Option<WorkspaceHold>,
}
impl Drop for Grant {
    fn drop(&mut self) {
        self.admission.update(|state| {
            state.release(
                &self.job,
                &self.session,
                &self.principal,
                self.workspace.as_ref(),
            );
            true
        });
    }
}

impl Admission {
    pub(crate) fn new(limits: Limits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            state: Mutex::new(State::default()),
            changes: watch::channel(0).0,
        })
    }
    /// Changes whenever a Job is queued, admitted, released or leaves the queue.
    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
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
    pub(crate) fn enqueue(self: &Arc<Self>, request: &Request) -> Ticket {
        let mut id = 0;
        self.update(|state| {
            state.nextWaiter += 1;
            id = state.nextWaiter;
            state.waiters.insert(
                id,
                Waiter {
                    job: request.job.clone(),
                    session: request.session.clone(),
                    principal: request.principal.clone(),
                    workspace: request.key(),
                    blocked: None,
                },
            );
            true
        });
        Ticket {
            admission: self.clone(),
            id,
        }
    }
    /// A recovered Job is already running: it is admitted before any queued
    /// Job and regardless of capacity and quotas, which it then counts towards.
    /// None while a foreground tool holds its workspace.
    pub(crate) fn recover(self: &Arc<Self>, request: &Request) -> Result<Option<Grant>> {
        let hold = match &request.workspace {
            Some(gate) => match gate.tryHold(true)? {
                Ok(hold) => Some(hold),
                Err(_) => return Ok(None),
            },
            None => None,
        };
        let workspace = request.key();
        self.update(|state| {
            state.admit(
                &request.job,
                &request.session,
                &request.principal,
                workspace.as_ref(),
            );
            true
        });
        Ok(Some(self.grant(request, workspace, hold)))
    }
    fn grant(
        self: &Arc<Self>,
        request: &Request,
        workspace: Option<String>,
        hold: Option<WorkspaceHold>,
    ) -> Grant {
        Grant {
            admission: self.clone(),
            job: request.job.clone(),
            session: request.session.clone(),
            principal: request.principal.clone(),
            workspace,
            _hold: hold,
        }
    }
    pub(crate) fn attempt(
        self: &Arc<Self>,
        ticket: &Ticket,
        request: &Request,
    ) -> Result<Decision> {
        let mut state = self.lock();
        let Some(waiter) = state.waiters.get_mut(&ticket.id) else {
            return Err(armillaryCore::Fault::new(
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
        let workspace = request.key();
        let hold = match &request.workspace {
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
            &request.job,
            &request.session,
            &request.principal,
            workspace.as_ref(),
        );
        drop(state);
        self.changes
            .send_modify(|count| *count = count.wrapping_add(1));
        Ok(Decision::Granted(self.grant(request, workspace, hold)))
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
                usage(&sessions, &waiter.session).running < self.limits.perSession
                    && usage(&principals, &waiter.principal).running < self.limits.perPrincipal
            };
            let admissible = |id: u64, waiter: &Waiter| {
                !chosen.contains(&id) && waiter.blocked.is_none() && quota(waiter)
            };
            let pick = real
                .waiters
                .iter()
                .filter(|(id, waiter)| admissible(**id, waiter))
                .filter(|(id, waiter)| match &waiter.workspace {
                    None => true,
                    // Earlier waiters for this workspace that could run go first.
                    Some(key) => {
                        !held.contains(&key)
                            && !real.waiters.range(..**id).any(|(other, earlier)| {
                                earlier.workspace.as_ref() == Some(key)
                                    && admissible(*other, earlier)
                            })
                    }
                })
                .min_by_key(|(id, waiter)| {
                    let principal = usage(&principals, &waiter.principal);
                    let session = usage(&sessions, &waiter.session);
                    (
                        principal.running,
                        principal.lastGrant,
                        session.running,
                        session.lastGrant,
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
                sessions.entry(waiter.session.clone()).or_default(),
                principals.entry(waiter.principal.clone()).or_default(),
            ] {
                usage.running += 1;
                usage.lastGrant = clock;
            }
            if let Some(key) = &waiter.workspace {
                held.push(key);
            }
            chosen.push(id);
        }
        false
    }
    fn reason(&self, state: &State, id: u64) -> Wait {
        let waiter = &state.waiters[&id];
        let wait = |waitingFor| Wait {
            waitingFor,
            holder: None,
            holderJobId: None,
            retry: false,
        };
        let byHolder = |job: &str, session: &str| {
            let same = session == waiter.session;
            Wait {
                waitingFor: JobAdmissionWait::Workspace,
                holder: Some(if same {
                    JobAdmissionHolder::Job
                } else {
                    JobAdmissionHolder::OtherSession
                }),
                holderJobId: same.then(|| job.to_string()),
                retry: false,
            }
        };
        if let Some(key) = &waiter.workspace {
            if let Some(holder) = state.holders.get(key) {
                return byHolder(&holder.job, &holder.session);
            }
            // An earlier waiter goes first only if it could run (see `admits`).
            let quota = |other: &Waiter| {
                state.session(&other.session).running < self.limits.perSession
                    && state.principal(&other.principal).running < self.limits.perPrincipal
            };
            if let Some((_, earlier)) = state.waiters.range(..id).find(|(_, earlier)| {
                earlier.workspace.as_ref() == Some(key)
                    && (earlier.blocked.is_some() || quota(earlier))
            }) {
                return match earlier.blocked {
                    Some(busy) => busy.into(),
                    None => byHolder(&earlier.job, &earlier.session),
                };
            }
        }
        if state.session(&waiter.session).running >= self.limits.perSession {
            return wait(JobAdmissionWait::SessionQuota);
        }
        if state.principal(&waiter.principal).running >= self.limits.perPrincipal {
            return wait(JobAdmissionWait::PrincipalQuota);
        }
        wait(JobAdmissionWait::HostCapacity)
    }
}

#[cfg(test)]
mod tests {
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
        job: &str,
        session: &str,
        principal: &str,
        workspace: Option<&Arc<Gate>>,
    ) -> Request {
        Request {
            job: job.into(),
            session: session.into(),
            // An empty name stands for the embedded Host's owner.
            principal: (!principal.is_empty()).then(|| principal.into()),
            workspace: workspace.map(|gate| gate.clone() as Arc<dyn WorkspaceGate>),
        }
    }
    fn limits(total: usize, perSession: usize, perPrincipal: usize) -> Arc<Admission> {
        Admission::new(Limits {
            total,
            perSession,
            perPrincipal,
        })
    }
    fn granted(admission: &Arc<Admission>, ticket: &Ticket, request: &Request) -> Option<Grant> {
        match admission.attempt(ticket, request).unwrap() {
            Decision::Granted(grant) => Some(grant),
            Decision::Waiting(_) => None,
        }
    }
    fn waiting(admission: &Arc<Admission>, ticket: &Ticket, request: &Request) -> Wait {
        match admission.attempt(ticket, request).unwrap() {
            Decision::Granted(_) => panic!("{} was admitted", request.job),
            Decision::Waiting(wait) => wait,
        }
    }

    #[test]
    fn jobsForABusyWorkspaceHoldNoSlotAndKeepTheirOrder() {
        let admission = limits(2, 2, 2);
        let (a, b) = (gate("a"), gate("b"));
        let first = request("1", "s", "p", Some(&a));
        let ticket = admission.enqueue(&first);
        let running = granted(&admission, &ticket, &first).unwrap();
        let (second, third) = (
            request("2", "s", "p", Some(&a)),
            request("3", "t", "q", Some(&a)),
        );
        let (secondTicket, thirdTicket) = (admission.enqueue(&second), admission.enqueue(&third));
        let wait = waiting(&admission, &secondTicket, &second);
        assert_eq!(wait.waitingFor, JobAdmissionWait::Workspace);
        assert_eq!(wait.holder, Some(JobAdmissionHolder::Job));
        assert_eq!(wait.holderJobId.as_deref(), Some("1"));
        // Another Session's holder or earlier waiter is never named.
        let wait = waiting(&admission, &thirdTicket, &third);
        assert_eq!(wait.holder, Some(JobAdmissionHolder::OtherSession));
        assert_eq!(wait.holderJobId, None);
        // The waiters take no slot: a Job for another workspace starts.
        let other = request("4", "t", "q", Some(&b));
        let otherTicket = admission.enqueue(&other);
        let _other = granted(&admission, &otherTicket, &other).unwrap();
        drop(running);
        // Submission order within the workspace, whatever the fairness order says.
        assert!(granted(&admission, &thirdTicket, &third).is_none());
        let _second = granted(&admission, &secondTicket, &second).unwrap();
    }

    #[test]
    fn aSingleSlotRotatesBetweenSessionsBeforeAge() {
        let admission = limits(1, 4, 4);
        let flood: Vec<Request> = (0..4)
            .map(|n| request(&format!("s1-{n}"), "s1", "", None))
            .collect();
        let tickets: Vec<Ticket> = flood
            .iter()
            .map(|request| admission.enqueue(request))
            .collect();
        let first = granted(&admission, &tickets[0], &flood[0]).unwrap();
        let late = request("s2-0", "s2", "", None);
        let lateTicket = admission.enqueue(&late);
        assert_eq!(
            waiting(&admission, &lateTicket, &late).waitingFor,
            JobAdmissionWait::HostCapacity
        );
        drop(first);
        // s1 was admitted last; s2 never was, so it goes first despite its age.
        assert!(granted(&admission, &tickets[1], &flood[1]).is_none());
        let second = granted(&admission, &lateTicket, &late).unwrap();
        drop(second);
        let _third = granted(&admission, &tickets[1], &flood[1]).unwrap();
    }

    #[test]
    fn quotasLimitRunningJobsAndAreReportedInOrder() {
        let admission = limits(4, 1, 2);
        let one = request("1", "s1", "p", None);
        let ticket = admission.enqueue(&one);
        let _one = granted(&admission, &ticket, &one).unwrap();
        let sameSession = request("2", "s1", "p", None);
        let sameTicket = admission.enqueue(&sameSession);
        assert_eq!(
            waiting(&admission, &sameTicket, &sameSession).waitingFor,
            JobAdmissionWait::SessionQuota
        );
        let otherSession = request("3", "s2", "p", None);
        let otherTicket = admission.enqueue(&otherSession);
        let _three = granted(&admission, &otherTicket, &otherSession).unwrap();
        let third = request("4", "s3", "p", None);
        let thirdTicket = admission.enqueue(&third);
        assert_eq!(
            waiting(&admission, &thirdTicket, &third).waitingFor,
            JobAdmissionWait::PrincipalQuota
        );
        // Another Principal still gets the free slot.
        let stranger = request("5", "s4", "q", None);
        let strangerTicket = admission.enqueue(&stranger);
        assert!(granted(&admission, &strangerTicket, &stranger).is_some());
    }

    #[test]
    fn aWorkspaceHeldOutsideTheJobsIsRetriedWithoutBlockingOthers() {
        let admission = limits(1, 1, 1);
        let (a, b) = (gate("a"), gate("b"));
        a.1.store(2, Ordering::SeqCst);
        let blocked = request("1", "s1", "", Some(&a));
        let blockedTicket = admission.enqueue(&blocked);
        let wait = waiting(&admission, &blockedTicket, &blocked);
        assert_eq!(
            (wait.waitingFor, wait.holder, wait.retry),
            (
                JobAdmissionWait::Workspace,
                Some(JobAdmissionHolder::External),
                true
            )
        );
        let free = request("2", "s2", "q", Some(&b));
        let freeTicket = admission.enqueue(&free);
        let running = granted(&admission, &freeTicket, &free).unwrap();
        a.1.store(1, Ordering::SeqCst);
        assert_eq!(
            waiting(&admission, &blockedTicket, &blocked).waitingFor,
            JobAdmissionWait::HostCapacity
        );
        drop(running);
        assert_eq!(
            waiting(&admission, &blockedTicket, &blocked).holder,
            Some(JobAdmissionHolder::Run)
        );
        a.1.store(0, Ordering::SeqCst);
        assert!(granted(&admission, &blockedTicket, &blocked).is_some());
    }

    #[test]
    fn recoveredJobsCountTowardsLimitsAndHoldTheirWorkspace() {
        let admission = limits(1, 1, 1);
        let a = gate("a");
        let recovered = admission
            .recover(&request("1", "s1", "", Some(&a)))
            .unwrap()
            .unwrap();
        let queued = request("2", "s2", "", Some(&a));
        let ticket = admission.enqueue(&queued);
        assert_eq!(
            waiting(&admission, &ticket, &queued).waitingFor,
            JobAdmissionWait::Workspace
        );
        drop(recovered);
        assert!(granted(&admission, &ticket, &queued).is_some());
        // A cancelled waiter leaves the queue with its ticket.
        let cancelled = admission.enqueue(&request("3", "s3", "", Some(&a)));
        drop(cancelled);
        assert!(admission.state.lock().unwrap().waiters.is_empty());
    }
}
