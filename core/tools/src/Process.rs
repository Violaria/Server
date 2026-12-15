//! The process group of one child, shared by every subprocess this crate starts.
use tokio::process::Child;

/// A child spawned with `process_group(0)` leads a group that holds all of its
/// descendants. The group is killed when this value is dropped while armed, so
/// no exit path of the caller can leave a descendant running.
pub(crate) struct ProcessGroup {
    Leader: rustix::process::Pid,
    Armed: bool,
}
impl ProcessGroup {
    /// `None` when the child has already been reaped and has no identifier.
    pub fn Of(Child: &Child) -> Option<Self> {
        let Leader = rustix::process::Pid::from_raw(i32::try_from(Child.id()?).ok()?)?;
        Some(Self {
            Leader,
            Armed: true,
        })
    }
    pub fn Terminate(&self) {
        if self.Armed {
            // The group may already be gone; a kill that finds nothing leaves nothing to clean up.
            if rustix::process::kill_process_group(self.Leader, rustix::process::Signal::KILL)
                .is_err()
            {
                eprintln!("Worker process group termination failed");
            }
        }
    }
    /// The leader has been reaped: its identifier may now belong to another
    /// process and must not be signalled again.
    pub fn Disarm(&mut self) {
        self.Armed = false;
    }
}
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.Terminate();
    }
}
