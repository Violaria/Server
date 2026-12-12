//! In-process workspace claims composed with an adapter's external lease.
use crate::Result;
use std::collections::{HashMap, hash_map::Entry};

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

/// The caller serializes claims with its own admission decision.
#[derive(Default)]
pub struct Claims<T> {
    Held: HashMap<String, (String, T)>,
}
impl<T> Claims<T> {
    pub fn TryClaim(&mut self, Key: &str, Owner: &str, Context: T) -> bool {
        let Entry::Vacant(Slot) = self.Held.entry(Key.to_owned()) else {
            return false;
        };
        Slot.insert((Owner.to_owned(), Context));
        true
    }
    pub fn Holder(&self, Key: &str) -> Option<(&str, &T)> {
        self.Held
            .get(Key)
            .map(|(Owner, Context)| (Owner.as_str(), Context))
    }
    pub fn Keys(&self) -> impl Iterator<Item = &String> {
        self.Held.keys()
    }
    pub fn Release(&mut self, Key: &str, Owner: &str) {
        if self
            .Holder(Key)
            .is_some_and(|(Current, _)| Current == Owner)
        {
            self.Held.remove(Key);
        }
    }
}

#[test]
fn OnlyTheCurrentOwnerMayReleaseAWorkspace() {
    let mut Held = Claims::default();
    assert!(Held.TryClaim("a", "one", 1));
    assert!(!Held.TryClaim("a", "two", 2));
    Held.Release("a", "two");
    assert_eq!(Held.Holder("a"), Some(("one", &1)));
    Held.Release("a", "one");
    assert!(Held.TryClaim("a", "two", 2));
    Held.Release("a", "one");
    assert_eq!(Held.Holder("a"), Some(("two", &2)));
}
