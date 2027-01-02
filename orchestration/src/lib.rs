//! Execution policy for a server. The caller supplies every service and journal.
use ArmillaryProtocol::*;
use ArmillaryServerPorts::*;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering},
};
mod AutomaticCompaction;
mod BackgroundSummarization;
mod ChunkedCompaction;
mod Compaction;
mod Deferent;
mod Driving;
mod Epicycle;
pub mod Escapement;
mod LastTurn;
mod Registration;
mod Scheduling;
pub use Registration::Executors;

/// A single invocation borrows the already scoped model, tool and hook ports.
pub struct Execution<'a>(pub &'a Runtime);
impl std::ops::Deref for Execution<'_> {
    type Target = Runtime;
    fn deref(&self) -> &Runtime {
        self.0
    }
}
