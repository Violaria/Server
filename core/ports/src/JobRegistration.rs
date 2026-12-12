//! Execution policy registered by the adapter and preserved when a Job is accepted.
use crate::{Fault, Result, SessionSnapshot};
use ArmillaryProtocol::JobPlan;
use serde_json::Value;

/// Which device operation the executor makes available to a Session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeviceOperation {
    Command,
    Transfer,
}

/// The direct workflow entry previews the same executor that receives the Job.
pub trait WorkflowPlanner: Send + Sync {
    fn Plan(&self, Snapshot: &SessionSnapshot, Input: &Value) -> Result<JobPlan>;
}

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
}
