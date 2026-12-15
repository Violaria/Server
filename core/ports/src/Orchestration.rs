//! Typed execution slots. The caller retains the journal, authority and cancellation controls.
use crate::{AgentJournal, Fault, Result, RunJournal, Runtime, SessionContext};
use ArmillaryProtocol::{CompactionRequest, WorkflowRunInput};
use async_trait::async_trait;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub enum RunAction<'a> {
    Generate,
    Workflow(&'a WorkflowRunInput),
    Compact(&'a CompactionRequest),
}

#[async_trait]
pub trait RunExecutor: Send + Sync {
    async fn Execute(
        &self,
        Services: &Runtime,
        Context: SessionContext,
        Journal: Arc<dyn RunJournal>,
        Action: RunAction<'_>,
    ) -> Result<()>;
}

#[async_trait]
pub trait AgentExecutor: Send + Sync {
    async fn Execute(
        &self,
        Services: &Runtime,
        Context: &SessionContext,
        Journal: &dyn AgentJournal,
        MaxTokensPerTurn: u64,
    ) -> Result<Value>;
}

/// One executor per execution role, bound before the Host admits work.
pub struct Executors {
    pub Schedule: Arc<dyn Schedule>,
    pub Workflows: Arc<dyn crate::Workflow::WorkflowExecutor>,
    pub Runs: Arc<dyn RunExecutor>,
    pub Agents: Arc<dyn AgentExecutor>,
}

#[async_trait]
pub trait BackgroundService: Send + Sync {
    /// Called on startup and on subsequent ticks, never concurrently for a registration.
    async fn Wake(&self, Shutdown: CancellationToken) -> Result<()>;
}

#[derive(Default)]
pub struct BackgroundServices {
    Entries: BTreeMap<String, Registration>,
}
impl BackgroundServices {
    pub fn Register(
        &mut self,
        Name: &str,
        Every: Duration,
        Service: Arc<dyn BackgroundService>,
    ) -> Result<()> {
        self.RegisterWithSignal(Name, Every, Service, None)
    }
    pub fn RegisterWithSignal(
        &mut self,
        Name: &str,
        Every: Duration,
        Service: Arc<dyn BackgroundService>,
        Signal: Option<Box<dyn ChangeSignal>>,
    ) -> Result<()> {
        if Name.trim().is_empty() || Every.is_zero() || self.Entries.contains_key(Name) {
            return Err(Fault::New(
                "Config.Intervals",
                "A background service requires a unique name and a positive interval",
            ));
        }
        self.Entries.insert(
            Name.to_owned(),
            Registration {
                Every,
                Service,
                Signal,
            },
        );
        Ok(())
    }

    pub fn IntoEntries(self) -> impl Iterator<Item = (String, Registration)> {
        self.Entries.into_iter()
    }
}

#[async_trait]
pub trait ChangeSignal: Send {
    async fn Changed(&mut self);
}
pub struct Registration {
    pub Every: Duration,
    pub Service: Arc<dyn BackgroundService>,
    pub Signal: Option<Box<dyn ChangeSignal>>,
}

#[async_trait]
pub trait Maintenance: Send + Sync {
    async fn Capture(&self) -> Result<bool>;
    async fn Generate(&self, Shutdown: &CancellationToken) -> Result<bool>;
    async fn Upkeep(&self) -> Result<()>;
    async fn Cleanup(&self, Shutdown: &CancellationToken) -> Result<()>;
}
pub struct Occurrence {
    pub Nominal: u64,
    pub State: &'static str,
    pub Key: String,
    pub Hash: String,
    pub Next: Option<(u64, u64)>,
}

pub trait Schedule: Send + Sync {
    fn Memory(
        &self,
        Services: &mut BackgroundServices,
        Port: Arc<dyn Maintenance>,
        Scan: Duration,
        Upkeep: Duration,
        Signals: [Box<dyn ChangeSignal>; 3],
    ) -> Result<()>;
    fn SessionCrons(
        &self,
        Services: &mut BackgroundServices,
        Every: Duration,
        Scan: Arc<dyn BackgroundService>,
    ) -> Result<()>;
    fn Triggers(
        &self,
        Services: &mut BackgroundServices,
        Every: Duration,
        Scan: Arc<dyn BackgroundService>,
    ) -> Result<()>;
    fn Due(&self, Trigger: &ArmillaryProtocol::TriggerView, Now: u64)
    -> Result<Option<Occurrence>>;
}
