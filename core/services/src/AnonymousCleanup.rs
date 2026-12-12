//! Periodic cleanup of closed and detached anonymous Sessions.
use crate::*;
const Sweep: Duration = Duration::from_secs(60);

impl ServerCore {
    /// Deletes an anonymous Session once it is closed: its worktree, its
    /// records and its artifact files. A Session still closing is left for
    /// the next sweep.
    pub(crate) async fn EraseAnonymous(&self, View: &SessionView) -> Result<()> {
        if View.State != SessionState::Closed {
            return Ok(());
        }
        if let Some(Worktree) = &View.Worktree
            && self.Workspace.ManagesWorktrees()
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
            self.Gateway.ReleaseCachedContents(&View.Id).await,
        );
        self.Store.EraseAnonymousSession(&View.Id).await?;
        self.Sessions.ForgetAnonymous(&View.Id);
        Ok(())
    }
    /// Closes the anonymous Sessions whose lease ran out, or all of them when
    /// `all`, and deletes those that are closed.
    async fn SweepAnonymous(&self, All: bool) -> Result<()> {
        for View in self.Store.AnonymousSessions().await? {
            let View = if matches!(View.State, SessionState::Closing | SessionState::Closed)
                || !(All || self.Sessions.AnonymousExpired(&View.Id))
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
