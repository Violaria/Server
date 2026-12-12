//! Anonymous Sessions: hidden from lists, kept from memory and crons, and
//! deleted when they close. A Session stays attached while an event stream is
//! open on it; an hour after the last stream closed the Host closes it, and a
//! Host that starts deletes every anonymous Session it finds.
use crate::*;
use ArmillaryProtocol::SessionSnapshot;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// How long an anonymous Session stays open without an attached client.
pub(crate) const Lease: Duration = Duration::from_secs(3600);
/// The tools whose effect outlives the Session.
const Unavailable: &[&str] = &[
    "MemoryWrite",
    "MemoryForget",
    "CronCreate",
    "CronList",
    "CronDelete",
];

/// Removes the tools an anonymous Session does not offer from the snapshot a
/// Run executes with.
pub(crate) fn Restrict(Snapshot: &mut SessionSnapshot) {
    let Kept = |Name: &String| !Unavailable.contains(&Name.as_str());
    let Permissions = &mut Snapshot.Recipe.Permissions;
    Permissions.AllowedTools.retain(Kept);
    Permissions.RequireApproval.retain(Kept);
    if let Some(Deferred) = &mut Permissions.DeferredTools {
        Deferred.retain(Kept);
    }
    Snapshot.ToolDefinitions.retain(|Tool| Kept(&Tool.Name));
}

/// The open event streams of each anonymous Session, and when the last one closed.
#[derive(Clone, Default)]
pub(crate) struct Leases(Arc<std::sync::Mutex<HashMap<String, (usize, Instant)>>>);

impl Leases {
    fn Lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, (usize, Instant)>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Starts the lease of a new Session.
    fn Start(&self, Session: &str) {
        self.Lock().insert(Session.into(), (0, Instant::now()));
    }
    /// Whether the Session has had no stream for `Lease`. A Session this
    /// Host has not seen starts its lease now.
    fn Expired(&self, Session: &str) -> bool {
        let mut Held = self.Lock();
        let (Streams, Since) = Held.entry(Session.into()).or_insert((0, Instant::now()));
        *Streams == 0 && Since.elapsed() >= Lease
    }
    fn Forget(&self, Session: &str) {
        self.Lock().remove(Session);
    }
}

/// An event stream open on a Session; dropping it detaches the stream.
pub struct Attachment {
    Leases: Leases,
    Session: String,
}
impl Drop for Attachment {
    fn drop(&mut self) {
        if let Some((Streams, Since)) = self.Leases.Lock().get_mut(&self.Session) {
            *Streams = Streams.saturating_sub(1);
            *Since = Instant::now();
        }
    }
}

impl SessionService {
    pub(crate) fn ForgetAnonymous(&self, Session: &str) {
        self.AnonymousLeases.Forget(Session);
    }
    pub(crate) fn AnonymousExpired(&self, Session: &str) -> bool {
        self.AnonymousLeases.Expired(Session)
    }

    /// Records an event stream on `session` for as long as the returned
    /// value lives. The Server holds one for each stream it serves.
    pub fn Attach(&self, Session: &str) -> Attachment {
        let mut Held = self.AnonymousLeases.Lock();
        let Entry = Held.entry(Session.into()).or_insert((0, Instant::now()));
        Entry.0 += 1;
        drop(Held);
        Attachment {
            Leases: self.AnonymousLeases.clone(),
            Session: Session.into(),
        }
    }
    pub(crate) fn StartAnonymousLease(&self, Session: &str) {
        self.AnonymousLeases.Start(Session);
    }
}
