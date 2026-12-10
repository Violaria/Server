//! The process group of one child, shared by every subprocess this crate starts.
use tokio::process::Child;

/// A child spawned with `process_group(0)` leads a group that holds all of its
/// descendants. The group is killed when this value is dropped while armed, so
/// no exit path of the caller can leave a descendant running.
pub(crate) struct ProcessGroup {
    leader: rustix::process::Pid,
    armed: bool,
}
impl ProcessGroup {
    /// `None` when the child has already been reaped and has no identifier.
    pub fn of(child: &Child) -> Option<Self> {
        let leader = rustix::process::Pid::from_raw(i32::try_from(child.id()?).ok()?)?;
        Some(Self {
            leader,
            armed: true,
        })
    }
    pub fn terminate(&self) {
        if self.armed {
            // The group may already be gone; a kill that finds nothing leaves nothing to clean up.
            let _ = rustix::process::kill_process_group(self.leader, rustix::process::Signal::KILL);
        }
    }
    /// The leader has been reaped: its identifier may now belong to another
    /// process and must not be signalled again.
    pub fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.terminate();
    }
}
