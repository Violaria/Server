//! Execution policy registered by the adapter and preserved when a Job is accepted.
use crate::{Fault, Result};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionClass {
    Task,
    Capability,
    Workflow,
}
impl ExecutionClass {
    pub fn StoredName(self) -> &'static str {
        match self {
            Self::Task => "Task",
            Self::Capability => "Capability",
            Self::Workflow => "Workflow",
        }
    }
    pub fn FromStored(Name: &str) -> Result<Self> {
        match Name {
            "Task" => Ok(Self::Task),
            "Capability" => Ok(Self::Capability),
            "Workflow" => Ok(Self::Workflow),
            _ => Err(Fault::New(
                "Job.Config",
                "Unknown stored Job execution class",
            )),
        }
    }
    /// Used only by the pre-registration Store API. New submissions pass their executor's declared class.
    pub fn ForLegacyKind(Kind: &str) -> Self {
        match Kind {
            "Escapement" => Self::Workflow,
            "Capability" | "MediaRender" => Self::Capability,
            _ => Self::Task,
        }
    }
}
