//! Anonymous Sessions: hidden from lists, kept from memory and crons, and
//! deleted when they close. A Session stays attached while an event stream is
//! open on it; an hour after the last stream closed the Host closes it, and a
//! Host that starts deletes every anonymous Session it finds.
use crate::*;
use ArmillaryProtocol::{SessionSnapshot, SessionState, WorktreeRemoveRequest};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// How long an anonymous Session stays open without an attached client.
pub(crate) const Lease: Duration = Duration::from_secs(3600);
/// How often the Host looks for anonymous Sessions to close or delete.
const Sweep: Duration = Duration::from_secs(60);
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

impl Host {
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
    /// Deletes an anonymous Session once it is closed: its worktree, its
    /// records and its artifact files. A Session still closing is left for
    /// the next sweep.
    pub(crate) async fn EraseAnonymous(&self, View: &SessionView) -> Result<()> {
        if View.State != SessionState::Closed {
            return Ok(());
        }
        if let Some(Worktree) = &View.Worktree
            && self.Worktrees.is_some()
        {
            self.RemoveWorktree(
                &Caller::LocalOwner,
                &Worktree.Id,
                WorktreeRemoveRequest {
                    DiscardChanges: Some(true),
                },
            )
            .await?;
        }
        let _Command = self.Sessions.Lock(&View.Id).await;
        crate::Supervision::Settled(
            "Releasing cached contents",
            self.ReleaseCachedContents(&View.Id).await,
        );
        self.Store.EraseAnonymousSession(&View.Id).await?;
        self.AnonymousLeases.Forget(&View.Id);
        Ok(())
    }
    /// Closes the anonymous Sessions whose lease ran out, or all of them when
    /// `all`, and deletes those that are closed.
    async fn SweepAnonymous(&self, All: bool) -> Result<()> {
        for View in self.Store.AnonymousSessions().await? {
            let View = if matches!(View.State, SessionState::Closing | SessionState::Closed)
                || !(All || self.AnonymousLeases.Expired(&View.Id))
            {
                View
            } else {
                self.Lifecycle(&Caller::LocalOwner, &View.Id, "close")
                    .await?
            };
            if let Err(Error) = self.EraseAnonymous(&View).await {
                eprintln!("Anonymous Session erasure: {}", Error.Code);
            }
        }
        Ok(())
    }
    /// Deletes the anonymous Sessions an earlier run of the Host left, then
    /// keeps closing and deleting those whose lease runs out.
    pub(crate) async fn StartAnonymousSessions(self: &Arc<Self>) -> Result<()> {
        self.SweepAnonymous(true).await?;
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        self.Tasks.spawn(async move {
            let mut Ticks = tokio::time::interval(Sweep);
            Ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased;_=Shutdown.cancelled()=>break,_=Ticks.tick()=>{}}
                let Some(Host) = Weak.upgrade() else { break };
                if let Err(Error) = Host.SweepAnonymous(false).await {
                    eprintln!("Anonymous Session sweep: {}", Error.Code);
                }
            }
        });
        Ok(())
    }
}
