//! Atomic Host-local gateway admission. A bucket belongs to dispatch time,
//! even when the final usage arrives after the next window has opened.
use super::*;
use ArmillaryProtocol::{
    GatewayInstancePolicy, GatewayPolicy, GatewayRateLimit, GatewayRatePage, GatewayRateQuery,
    GatewayRateReading, GatewayRateUsage, VersionRef,
};
use std::{collections::VecDeque, sync::Mutex as Lock};
use tokio::{sync::Notify, time::Instant};

const WindowSeconds: u64 = 60;
const ConcurrentRetryMs: u64 = 1000;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum Key {
    Instance(String, String, u64),
    Principal(String),
}
impl Key {
    fn Identity(&self) -> (&'static str, &str, Option<VersionRef>) {
        match self {
            Self::Instance(Id, Policy, Revision) => (
                "Instance",
                Id,
                Some(VersionRef {
                    Id: Policy.clone(),
                    Revision: *Revision,
                }),
            ),
            Self::Principal(Id) => ("Principal", Id, None),
        }
    }
}

#[derive(Default, Clone, Copy)]
pub struct RateCharge {
    pub Input: u64,
    pub Output: u64,
}

pub struct GatewayAdmission<'a> {
    pub Group: &'a str,
    pub Capacity: u64,
    pub Job: Option<&'a str>,
    pub Policy: &'a GatewayPolicy,
    pub Instance: &'a GatewayInstancePolicy,
    pub Principal: Option<(String, GatewayRateLimit)>,
    pub Charge: RateCharge,
    pub Interactive: bool,
    pub Cancel: &'a CancellationToken,
}

#[derive(Default)]
struct Bucket {
    Second: u64,
    Requests: u64,
    Tokens: RateCharge,
}
struct Window {
    Rate: GatewayRateLimit,
    Buckets: VecDeque<Bucket>,
    Concurrent: u64,
}
impl Window {
    fn Usage(&self) -> GatewayRateUsage {
        let mut Total = GatewayRateUsage {
            RequestsPerMinute: 0,
            InputTokensPerMinute: 0,
            OutputTokensPerMinute: 0,
            Concurrent: self.Concurrent,
        };
        for Bucket in &self.Buckets {
            Total.RequestsPerMinute += Bucket.Requests;
            Total.InputTokensPerMinute += Bucket.Tokens.Input;
            Total.OutputTokensPerMinute += Bucket.Tokens.Output;
        }
        Total
    }
    fn Add(&mut self, Second: u64, Charge: RateCharge) {
        if self.Buckets.back().is_none_or(|B| B.Second != Second) {
            self.Buckets.push_back(Bucket {
                Second,
                ..Bucket::default()
            });
        }
        let B = self.Buckets.back_mut().expect("current bucket");
        B.Requests += 1;
        B.Tokens.Input += Charge.Input;
        B.Tokens.Output += Charge.Output;
        self.Concurrent += 1;
    }
}

#[derive(Default)]
struct State {
    Windows: BTreeMap<Key, Window>,
    // Remote operations can settle on a later grant. Only live buckets need a receipt.
    Pending: BTreeMap<String, (u64, Vec<Key>, u64)>,
    Swept: Option<u64>,
}
impl State {
    fn Expire(&mut self, Second: u64) {
        if self.Swept == Some(Second) {
            return;
        }
        self.Swept = Some(Second);
        self.Windows.retain(|_, W| {
            while W
                .Buckets
                .front()
                .is_some_and(|B| B.Second + WindowSeconds <= Second)
            {
                W.Buckets.pop_front();
            }
            W.Concurrent > 0 || !W.Buckets.is_empty()
        });
        self.Pending
            .retain(|_, (At, ..)| *At + WindowSeconds > Second);
    }
}

pub(super) struct Book {
    Start: Instant,
    State: Lock<State>,
    Changed: Notify,
}
impl Default for Book {
    fn default() -> Self {
        Self {
            Start: Instant::now(),
            State: Lock::default(),
            Changed: Notify::new(),
        }
    }
}

struct Block {
    Error: Fault,
    Wake: Option<Instant>,
    Impossible: bool,
}
impl Book {
    fn Blocked(
        &self,
        State: &State,
        Limits: &[(Key, GatewayRateLimit)],
        Charge: RateCharge,
        Now: Instant,
    ) -> Option<Block> {
        let mut Worst: Option<Block> = None;
        for (Key, Rate) in Limits {
            let Window = State.Windows.get(Key);
            let (Scope, Id, _) = Key.Identity();
            let Refusal = |Measure: &str, Retry: u64| {
                Fault::New("Gateway.RateLimited", "Local gateway rate limit reached")
                    .Param(
                        "Limiter",
                        serde_json::json!({"Scope":Scope,"Id":Id,"Measure":Measure}),
                    )
                    .Param("RetryAfterMs", Retry)
            };
            for (Measure, Limit, Need, Field) in [
                (
                    "RequestsPerMinute",
                    Rate.RequestsPerMinute,
                    1,
                    (|B: &Bucket| B.Requests) as fn(&Bucket) -> u64,
                ),
                (
                    "InputTokensPerMinute",
                    Rate.InputTokensPerMinute,
                    Charge.Input,
                    |B: &Bucket| B.Tokens.Input,
                ),
                (
                    "OutputTokensPerMinute",
                    Rate.OutputTokensPerMinute,
                    Charge.Output,
                    |B: &Bucket| B.Tokens.Output,
                ),
            ] {
                let Some(Limit) = Limit else { continue };
                if Need > Limit {
                    return Some(Block {
                        Error: Refusal(Measure, 0),
                        Wake: None,
                        Impossible: true,
                    });
                }
                let mut Remaining = Limit - Need;
                if let Some(W) = Window {
                    for Bucket in W.Buckets.iter().rev() {
                        let Used = Field(Bucket);
                        if Used > Remaining {
                            let Wake =
                                self.Start + Duration::from_secs(Bucket.Second + WindowSeconds);
                            if Worst
                                .as_ref()
                                .and_then(|B| B.Wake)
                                .is_none_or(|At| Wake > At)
                            {
                                let Ms = Wake
                                    .saturating_duration_since(Now)
                                    .as_micros()
                                    .div_ceil(1000) as u64;
                                Worst = Some(Block {
                                    Error: Refusal(Measure, Ms),
                                    Wake: Some(Wake),
                                    Impossible: false,
                                });
                            }
                            break;
                        }
                        Remaining -= Used;
                    }
                }
            }
            if Worst.is_none()
                && Rate
                    .Concurrent
                    .is_some_and(|Max| Window.is_some_and(|W| W.Concurrent >= Max))
            {
                Worst = Some(Block {
                    Error: Refusal("Concurrent", ConcurrentRetryMs),
                    Wake: None,
                    Impossible: false,
                });
            }
        }
        Worst
    }

    fn Try(
        self: &Arc<Self>,
        Limits: &[(Key, GatewayRateLimit)],
        Charge: RateCharge,
        Permit: Option<&mut ResourcePermit>,
    ) -> Option<Block> {
        let mut State = self.State.lock().expect("rate state");
        let Now = Instant::now();
        let Second = (Now - self.Start).as_secs();
        State.Expire(Second);
        if let Some(Block) = self.Blocked(&State, Limits, Charge, Now) {
            return Some(Block);
        }
        if let Some(Permit) = Permit {
            let mut Keys = Vec::new();
            for (Key, Rate) in Limits {
                let W = State.Windows.entry(Key.clone()).or_insert_with(|| Window {
                    Rate: Rate.clone(),
                    Buckets: VecDeque::new(),
                    Concurrent: 0,
                });
                W.Rate = Rate.clone();
                W.Add(Second, Charge);
                Keys.push(Key.clone());
            }
            Permit.Rate = Some(Lease {
                Book: self.clone(),
                Keys,
                Second,
                Charge,
                Sent: false,
            });
        }
        None
    }
}

pub(super) struct Lease {
    Book: Arc<Book>,
    Keys: Vec<Key>,
    Second: u64,
    Charge: RateCharge,
    Sent: bool,
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut State = self.Book.State.lock().expect("rate state");
        for Key in &self.Keys {
            let W = State.Windows.get_mut(Key).expect("live rate lease");
            W.Concurrent -= 1;
            if !self.Sent
                && let Some(B) = W.Buckets.iter_mut().find(|B| B.Second == self.Second)
            {
                B.Requests -= 1;
                B.Tokens.Input -= self.Charge.Input;
                B.Tokens.Output -= self.Charge.Output;
            }
        }
        drop(State);
        self.Book.Changed.notify_waiters();
    }
}

impl ResourcePermit {
    /// A failed send-marker transaction leaves no charge.
    pub fn CommitRate(&mut self, Attempt: &str) {
        if let Some(Lease) = &mut self.Rate {
            Lease.Sent = true;
            if Lease.Charge.Output > 0 {
                Lease.Book.State.lock().expect("rate state").Pending.insert(
                    Attempt.into(),
                    (Lease.Second, Lease.Keys.clone(), Lease.Charge.Output),
                );
            }
        }
    }
}
impl ResourceScheduler {
    pub fn SettleRate(&self, Attempt: &str, Output: u64) {
        let mut State = self.Rates.State.lock().expect("rate state");
        let Some((At, Keys, Reserved)) = State.Pending.remove(Attempt) else {
            return;
        };
        for Key in Keys {
            if let Some(B) = State
                .Windows
                .get_mut(&Key)
                .and_then(|W| W.Buckets.iter_mut().find(|B| B.Second == At))
            {
                B.Tokens.Output = B.Tokens.Output - Reserved + Output;
            }
        }
        drop(State);
        self.Rates.Changed.notify_waiters();
    }

    pub fn RateReadings(&self, Query: GatewayRateQuery) -> GatewayRatePage {
        let mut State = self.Rates.State.lock().expect("rate state");
        State.Expire(self.Rates.Start.elapsed().as_secs());
        let Items: Vec<_> = State
            .Windows
            .iter()
            .skip(Query.Offset as usize)
            .take(Query.Limit as usize)
            .map(|(K, W)| {
                let (Scope, Id, Policy) = K.Identity();
                GatewayRateReading {
                    Scope: Scope.into(),
                    Id: Id.into(),
                    Policy,
                    Rate: W.Rate.clone(),
                    Usage: W.Usage(),
                }
            })
            .collect();
        let End = Query.Offset + Items.len() as u64;
        GatewayRatePage {
            Items,
            Next: (End < State.Windows.len() as u64).then_some(End),
        }
    }

    pub async fn AcquireGateway(&self, Request: GatewayAdmission<'_>) -> Result<ResourcePermit> {
        let GatewayAdmission {
            Group,
            Capacity,
            Job,
            Policy,
            Instance,
            Principal,
            Charge,
            Interactive,
            Cancel,
        } = Request;
        let mut Limits = Vec::new();
        if let Some(Rate) = &Instance.Rate {
            Limits.push((
                Key::Instance(
                    Instance.Instance.Id.clone(),
                    Instance.Id.clone(),
                    Instance.Revision,
                ),
                Rate.clone(),
            ));
        }
        if let Some((Id, Rate)) = Principal {
            Limits.push((Key::Principal(Id), Rate));
        }
        if Limits.is_empty() {
            return self
                .AcquireForJob(
                    Job,
                    Group,
                    Capacity,
                    Policy.MaxQueued,
                    Policy.MaxQueueMs,
                    Cancel,
                )
                .await;
        }
        // Background work can wait for a window rollover, but is still bounded
        // by the Host wait ceiling and the same shared queue capacity.
        let Wait = if Interactive {
            Policy.MaxQueueMs
        } else {
            crate::Limits::ResourceWaitMs
        };
        let Deadline = Instant::now() + Duration::from_millis(Wait);
        loop {
            if Cancel.is_cancelled() {
                return Err(Fault::Cancelled());
            }
            // Register before looking at the buckets so a release cannot be lost.
            let Changed = self.Rates.Changed.notified();
            tokio::pin!(Changed);
            Changed.as_mut().enable();
            let Block = match self.Rates.Try(&Limits, Charge, None) {
                Some(Block) => Block,
                None => {
                    let Left = Deadline
                        .saturating_duration_since(Instant::now())
                        .as_millis() as u64;
                    let mut Permit = self
                        .AcquireForJob(
                            Job,
                            Group,
                            Capacity,
                            Policy.MaxQueued,
                            Left.max(1).min(Policy.MaxQueueMs),
                            Cancel,
                        )
                        .await?;
                    match self.Rates.Try(&Limits, Charge, Some(&mut Permit)) {
                        None => return Ok(Permit),
                        Some(Block) => Block,
                    }
                }
            };
            if Block.Impossible || Instant::now() >= Deadline {
                return Err(Block.Error);
            }
            // Never occupy a GPU lane while waiting on another account.
            let _Ticket = self
                .QueueTicket(Group, Policy.MaxQueued)
                .await
                .map_err(|_| Block.Error.clone())?;
            let Next = Block.Wake.unwrap_or(Deadline).min(Deadline);
            tokio::select! {
                biased;
                _=Cancel.cancelled()=>return Err(Fault::Cancelled()),
                _=tokio::time::sleep_until(Deadline)=>return Err(self.Rates.Try(&Limits,Charge,None).map_or(Block.Error,|Latest| Latest.Error)),
                _=Changed=>{},
                _=tokio::time::sleep_until(Next)=>{},
            }
        }
    }
}

#[cfg(test)]
mod Tests;
