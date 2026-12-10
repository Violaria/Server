//! Anonymous Sessions: hidden from lists, kept from memory and crons, and
//! deleted when they close. A Session stays attached while an event stream is
//! open on it; an hour after the last stream closed the Host closes it, and a
//! Host that starts deletes every anonymous Session it finds.
use crate::*;
use armillaryProtocol::{SessionSnapshot, SessionState, WorktreeRemoveRequest};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// How long an anonymous Session stays open without an attached client.
pub(crate) const LEASE: Duration = Duration::from_secs(3600);
/// How often the Host looks for anonymous Sessions to close or delete.
const SWEEP: Duration = Duration::from_secs(60);
/// The tools whose effect outlives the Session.
const UNAVAILABLE: &[&str] = &[
    "MemoryWrite",
    "MemoryForget",
    "CronCreate",
    "CronList",
    "CronDelete",
];

/// Removes the tools an anonymous Session does not offer from the snapshot a
/// Run executes with.
pub(crate) fn restrict(snapshot: &mut SessionSnapshot) {
    let kept = |name: &String| !UNAVAILABLE.contains(&name.as_str());
    let permissions = &mut snapshot.recipe.permissions;
    permissions.allowedTools.retain(kept);
    permissions.requireApproval.retain(kept);
    if let Some(deferred) = &mut permissions.deferredTools {
        deferred.retain(kept);
    }
    snapshot.toolDefinitions.retain(|tool| kept(&tool.name));
}

/// The open event streams of each anonymous Session, and when the last one closed.
#[derive(Clone, Default)]
pub(crate) struct Leases(Arc<std::sync::Mutex<HashMap<String, (usize, Instant)>>>);

impl Leases {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, (usize, Instant)>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Starts the lease of a new Session.
    fn start(&self, session: &str) {
        self.lock().insert(session.into(), (0, Instant::now()));
    }
    /// Whether the Session has had no stream for `LEASE`. A Session this
    /// Host has not seen starts its lease now.
    fn expired(&self, session: &str) -> bool {
        let mut leases = self.lock();
        let (streams, since) = leases.entry(session.into()).or_insert((0, Instant::now()));
        *streams == 0 && since.elapsed() >= LEASE
    }
    fn forget(&self, session: &str) {
        self.lock().remove(session);
    }
}

/// An event stream open on a Session; dropping it detaches the stream.
pub struct Attachment {
    leases: Leases,
    session: String,
}
impl Drop for Attachment {
    fn drop(&mut self) {
        if let Some((streams, since)) = self.leases.lock().get_mut(&self.session) {
            *streams = streams.saturating_sub(1);
            *since = Instant::now();
        }
    }
}

impl Host {
    /// Records an event stream on `session` for as long as the returned
    /// value lives. The Server holds one for each stream it serves.
    pub fn attach(&self, session: &str) -> Attachment {
        let mut leases = self.anonymousLeases.lock();
        let entry = leases.entry(session.into()).or_insert((0, Instant::now()));
        entry.0 += 1;
        drop(leases);
        Attachment {
            leases: self.anonymousLeases.clone(),
            session: session.into(),
        }
    }
    pub(crate) fn startAnonymousLease(&self, session: &str) {
        self.anonymousLeases.start(session);
    }
    /// Deletes an anonymous Session once it is closed: its worktree, its
    /// records and its artifact files. A Session still closing is left for
    /// the next sweep.
    pub(crate) async fn eraseAnonymous(&self, view: &SessionView) -> Result<()> {
        if view.state != SessionState::Closed {
            return Ok(());
        }
        if let Some(worktree) = &view.worktree
            && self.worktrees.is_some()
        {
            self.removeWorktree(
                &Caller::LocalOwner,
                &worktree.id,
                WorktreeRemoveRequest {
                    discardChanges: Some(true),
                },
            )
            .await?;
        }
        let _command = self.sessions.lock(&view.id).await;
        self.store.eraseAnonymousSession(&view.id).await?;
        self.anonymousLeases.forget(&view.id);
        Ok(())
    }
    /// Closes the anonymous Sessions whose lease ran out, or all of them when
    /// `all`, and deletes those that are closed.
    async fn sweepAnonymous(&self, all: bool) -> Result<()> {
        for view in self.store.anonymousSessions().await? {
            let view = if matches!(view.state, SessionState::Closing | SessionState::Closed)
                || !(all || self.anonymousLeases.expired(&view.id))
            {
                view
            } else {
                self.lifecycle(&Caller::LocalOwner, &view.id, "close")
                    .await?
            };
            if let Err(error) = self.eraseAnonymous(&view).await {
                eprintln!("Anonymous Session erasure: {}", error.code);
            }
        }
        Ok(())
    }
    /// Deletes the anonymous Sessions an earlier run of the Host left, then
    /// keeps closing and deleting those whose lease runs out.
    pub(crate) async fn startAnonymousSessions(self: &Arc<Self>) -> Result<()> {
        self.sweepAnonymous(true).await?;
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        self.tasks.spawn(async move {
            let mut ticks = tokio::time::interval(SWEEP);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased;_=shutdown.cancelled()=>break,_=ticks.tick()=>{}}
                let Some(host) = weak.upgrade() else { break };
                if let Err(error) = host.sweepAnonymous(false).await {
                    eprintln!("Anonymous Session sweep: {}", error.code);
                }
            }
        });
        Ok(())
    }
}
