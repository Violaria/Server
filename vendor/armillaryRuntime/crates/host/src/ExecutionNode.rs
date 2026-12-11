//! Execution nodes own tickets and leases, independently of the controller Session.
use crate::*;
use ArmillaryCore::Principals::{Caller, Resource};
use ArmillaryTools::{NodeCommands, Tools};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionNodeConfig {
    pub Id: String,
    pub Workspaces: BTreeMap<String, Vec<String>>,
    pub MaxConcurrent: usize,
}

impl ExecutionNodeConfig {
    pub(crate) fn Validate(&self, Config: &HostConfig) -> Result<()> {
        let Execution = Config.Execution.as_ref().ok_or_else(Configuration)?;
        if !Identifier(&self.Id)
            || self.Workspaces.is_empty()
            || !(1..=32).contains(&self.MaxConcurrent)
            || self.Workspaces.iter().any(|(Workspace, Programs)| {
                !Identifier(Workspace)
                    || !Config.Workspaces.contains_key(Workspace)
                    || Programs.is_empty()
                    || Programs
                        .iter()
                        .any(|Program| !Execution.Programs.contains_key(Program))
            })
        {
            return Err(Configuration());
        }
        Ok(())
    }
}

pub(crate) fn Identifier(Value: &str) -> bool {
    let mut Bytes = Value.bytes();
    Value.len() <= 64
        && Bytes
            .next()
            .is_some_and(|First| First.is_ascii_alphanumeric())
        && Bytes.all(|Entry| Entry.is_ascii_alphanumeric() || matches!(Entry, b'_' | b'-'))
}

pub(crate) fn Now() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

pub(crate) fn Checked<T: Serialize>(Schema: &str, Value: &T) -> Result<()> {
    let Raw = ArmillaryCore::StableJson::ToVec(Value)
        .map_err(|_| Fault::New("Request.Invalid", "Could not encode execution request"))?;
    if Raw.len() > LimitExecutionRequestBytes as usize {
        return Err(Fault::New(
            "Execution.Limit",
            "Execution request exceeds its limit",
        ));
    }
    let Value = serde_json::from_slice(&Raw)
        .map_err(|_| Fault::New("Request.Invalid", "Could not decode execution request"))?;
    ArmillaryProtocol::ValidateDocument(Schema, &Value).map_err(|_| {
        Fault::New(
            "Request.Invalid",
            "Execution request does not match the protocol",
        )
    })
}

fn Configuration() -> Fault {
    Fault::New(
        "Execution.Config",
        "Execution node grants or sandbox configuration are invalid",
    )
}

fn Forbidden() -> Fault {
    Fault::New("Execution.Denied", "Execution is not granted on this node")
}

pub(crate) fn Active(State: &ExecutionState) -> bool {
    matches!(State, ExecutionState::Accepted | ExecutionState::Running)
}

pub(crate) struct ExecutionNode {
    Config: ExecutionNodeConfig,
    Commands: Arc<NodeCommands>,
    Store: Store,
    Controls: Mutex<BTreeMap<String, CancellationToken>>,
    Gate: Arc<Mutex<()>>,
    Preparations: Arc<tokio::sync::Semaphore>,
    Shutdown: CancellationToken,
    Tasks: TaskTracker,
}

struct Dispatch {
    Owner: String,
    Ticket: ExecutionTicket,
    Preview: CommandToolPreview,
    Cancellation: CancellationToken,
}

impl ExecutionNode {
    pub(crate) async fn Open(
        Config: ExecutionNodeConfig,
        Tools: Arc<Tools>,
        Store: Store,
    ) -> Result<Arc<Self>> {
        Store.RecoverExecutions().await?;
        Ok(Arc::new(Self {
            Preparations: Arc::new(tokio::sync::Semaphore::new(Config.MaxConcurrent)),
            Config,
            Commands: Arc::new(NodeCommands::New(Tools)?),
            Store,
            Controls: Mutex::default(),
            Gate: Arc::default(),
            Shutdown: CancellationToken::new(),
            Tasks: TaskTracker::new(),
        }))
    }

    fn Authorize(&self, Caller: &Caller, Workspace: &str) -> Result<()> {
        if !Caller.HasScope(&Scope::ExecutionsRun)
            || !Caller.Allows(Resource::Workspaces, Workspace)
            || !self.Config.Workspaces.contains_key(Workspace)
        {
            return Err(Forbidden());
        }
        Ok(())
    }

    async fn Prepare(
        &self,
        Caller: &Caller,
        Draft: &ExecutionDraft,
    ) -> Result<ExecutionPreparation> {
        Checked("ExecutionDraft", Draft)?;
        self.Authorize(Caller, &Draft.WorkspaceId)?;
        if Draft.NodeId != self.Config.Id
            || !self.Config.Workspaces[&Draft.WorkspaceId].contains(&Draft.Command.Program)
        {
            return Err(Forbidden());
        }
        let Slot = self.Preparations.clone().try_acquire_owned().map_err(|_| {
            Fault::New(
                "Execution.Capacity",
                "No command preparation slot is available",
            )
        })?;
        let Commands = self.Commands.clone();
        let Draft = Draft.clone();
        let Preview = tokio::task::spawn_blocking(move || {
            let _Slot = Slot;
            Commands.Prepare(&Draft)
        })
        .await
        .map_err(|_| Fault::New("Execution.Prepare", "Node could not prepare command"))??;
        Ok(ExecutionPreparation {
            NodeId: self.Config.Id.clone(),
            Preview,
            LeaseSeconds: LimitExecutionLeaseSeconds,
        })
    }

    async fn Accept(
        self: &Arc<Self>,
        Caller: &Caller,
        Ticket: &ExecutionTicket,
    ) -> Result<ExecutionView> {
        Checked("ExecutionTicket", Ticket)?;
        self.Authorize(Caller, &Ticket.Draft.WorkspaceId)?;
        let Fingerprint = ArmillaryCore::Digest(
            &ArmillaryCore::StableJson::ToVec(Ticket)
                .map_err(|_| Fault::New("Request.Invalid", "Could not encode execution ticket"))?,
        );
        if let Some(View) = self
            .Store
            .RepeatedExecution(Caller.Owner(), &Ticket.Id, &Fingerprint)
            .await?
        {
            return Ok(View);
        }
        let Prepared = self.Prepare(Caller, &Ticket.Draft).await?;
        if Prepared.Preview.Digest != Ticket.PreviewDigest {
            return Err(Fault::New(
                "Execution.Conflict",
                "Approved execution preview has changed",
            ));
        }
        let Gate = self.Gate.clone().lock_owned().await;
        if let Some(View) = self
            .Store
            .RepeatedExecution(Caller.Owner(), &Ticket.Id, &Fingerprint)
            .await?
        {
            return Ok(View);
        }
        if self.Shutdown.is_cancelled()
            || self.Controls.lock().await.len() >= self.Config.MaxConcurrent
        {
            return Err(Fault::New(
                "Execution.Capacity",
                "No execution slot is available",
            ));
        }
        let Node = self.clone();
        let Owner = Caller.Owner().to_owned();
        let Ticket = Ticket.clone();
        // Finish admission even when the HTTP client drops the submission reply.
        self.Tasks
            .spawn(async move {
                let _Gate = Gate;
                let ExpiresAt = Now() + Prepared.Preview.Command.TimeoutSeconds * 1000;
                let View = ExecutionView {
                    Id: Ticket.Id.clone(),
                    NodeId: Node.Config.Id.clone(),
                    WorkspaceId: Ticket.Draft.WorkspaceId.clone(),
                    PreviewDigest: Ticket.PreviewDigest.clone(),
                    State: ExecutionState::Accepted,
                    ExpiresAt,
                    LeaseUntil: (Now() + LimitExecutionLeaseSeconds * 1000).min(ExpiresAt),
                    Outcome: None,
                    FaultCode: None,
                };
                let (View, Fresh) = Node
                    .Store
                    .RecordExecution(&Owner, &Fingerprint, &View)
                    .await?;
                if Fresh {
                    Node.Launch(Owner, Ticket, Prepared.Preview).await;
                }
                Ok(View)
            })
            .await
            .map_err(|_| {
                Fault::New(
                    "Execution.Unavailable",
                    "Node admission task was interrupted",
                )
            })?
    }

    async fn Launch(
        self: &Arc<Self>,
        Owner: String,
        Ticket: ExecutionTicket,
        Preview: CommandToolPreview,
    ) {
        let Cancellation = self.Shutdown.child_token();
        self.Controls
            .lock()
            .await
            .insert(Ticket.Id.clone(), Cancellation.clone());
        let Dispatch = Dispatch {
            Owner,
            Ticket,
            Preview,
            Cancellation,
        };
        let Worker = self.clone();
        let Manager = self.clone();
        let Owner = Dispatch.Owner.clone();
        let Id = Dispatch.Ticket.Id.clone();
        crate::Supervision::Supervise(
            &self.Tasks,
            async move { Worker.Run(Dispatch).await },
            move |Exit| async move {
                if let Err(Error) = Exit.and_then(|Inner| Inner) {
                    crate::Supervision::Settled(
                        "Settling node execution",
                        Manager
                            .Store
                            .UpdateExecution(&Owner, &Id, |View| {
                                View.State = ExecutionState::Unresolved;
                                View.FaultCode = Some(Error.Code);
                                Ok(())
                            })
                            .await,
                    );
                }
                Manager.Controls.lock().await.remove(&Id);
            },
        );
    }

    async fn LeaseDeadline(&self, Owner: &str, Id: &str) -> Result<()> {
        loop {
            let View = self.Store.ExecutionReceipt(Owner, Id).await?;
            let Remaining = View.LeaseUntil.min(View.ExpiresAt).saturating_sub(Now());
            if Remaining == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(Remaining)).await;
        }
    }

    async fn Run(&self, Dispatch: Dispatch) -> Result<()> {
        let Id = &Dispatch.Ticket.Id;
        let Owner = &Dispatch.Owner;
        self.Store
            .UpdateExecution(Owner, Id, |View| {
                if View.State != ExecutionState::Accepted {
                    return Err(Fault::New(
                        "Execution.Conflict",
                        "Execution was already started",
                    ));
                }
                View.State = ExecutionState::Running;
                Ok(())
            })
            .await?;
        let CommandToken = CancellationToken::new();
        let Execution =
            self.Commands
                .Invoke(&Dispatch.Ticket.Draft, Id, &CommandToken, Dispatch.Preview);
        tokio::pin!(Execution);
        let (mut State, mut Outcome) = tokio::select! {
            biased;
            Result = &mut Execution => {
                let Outcome = Result?;
                let State = if Dispatch.Cancellation.is_cancelled() && Outcome.IsError { ExecutionState::Cancelled }
                    else if Outcome.IsError { ExecutionState::Failed } else { ExecutionState::Completed };
                (State, Some(Outcome))
            }
            _ = Dispatch.Cancellation.cancelled() => (ExecutionState::Cancelled, None),
            Expiry = self.LeaseDeadline(Owner, Id) => {
                Expiry?;
                (ExecutionState::Expired, None)
            }
        };
        if Outcome.is_none() {
            CommandToken.cancel();
            let Result = tokio::time::timeout(Duration::from_secs(4), &mut Execution)
                .await
                .map_err(|_| {
                    Fault::New(
                        "Execution.Interrupted",
                        "Sandbox termination did not settle",
                    )
                })?;
            match Result {
                Ok(Value) if !Value.IsError => {
                    State = ExecutionState::Completed;
                    Outcome = Some(Value);
                }
                Ok(_) => {}
                Err(Error) if Error.Code == "Run.Cancelled" => {}
                Err(Error) => return Err(Error),
            }
        }
        self.Store
            .UpdateExecution(Owner, Id, |View| {
                View.State = State;
                View.Outcome = Outcome;
                Ok(())
            })
            .await?;
        Ok(())
    }

    async fn Get(&self, Caller: &Caller, Id: &str) -> Result<ExecutionView> {
        if !Caller.HasScope(&Scope::ExecutionsRun) {
            return Err(Forbidden());
        }
        let View = self.Store.ExecutionReceipt(Caller.Owner(), Id).await?;
        self.Authorize(Caller, &View.WorkspaceId)?;
        Ok(View)
    }

    async fn Renew(&self, Caller: &Caller, Id: &str) -> Result<ExecutionView> {
        self.Get(Caller, Id).await?;
        self.Store
            .UpdateExecution(Caller.Owner(), Id, |View| {
                let Clock = Now();
                if Active(&View.State) && Clock < View.LeaseUntil && Clock < View.ExpiresAt {
                    View.LeaseUntil =
                        (Clock + LimitExecutionLeaseSeconds * 1000).min(View.ExpiresAt);
                }
                Ok(())
            })
            .await
    }

    async fn Cancel(&self, Caller: &Caller, Id: &str) -> Result<ExecutionView> {
        let _Gate = self.Gate.lock().await;
        let View = self.Get(Caller, Id).await?;
        if let Some(Token) = self.Controls.lock().await.get(Id) {
            Token.cancel();
        }
        Ok(View)
    }

    pub(crate) async fn Stop(&self) {
        {
            let _Gate = self.Gate.lock().await;
            self.Shutdown.cancel();
            self.Tasks.close();
        }
        if tokio::time::timeout(Duration::from_secs(5), self.Tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Execution node shutdown deadline reached");
        }
    }
}

impl Host {
    fn Node(&self) -> Result<&Arc<ExecutionNode>> {
        self.ExecutionNode
            .as_ref()
            .ok_or_else(|| Fault::New("Execution.Disabled", "This Host has no execution node"))
    }

    pub async fn PrepareExecution(
        &self,
        Caller: &Caller,
        Draft: &ExecutionDraft,
    ) -> Result<ExecutionPreparation> {
        self.Node()?.Prepare(Caller, Draft).await
    }
    pub async fn AcceptExecution(
        &self,
        Caller: &Caller,
        Ticket: &ExecutionTicket,
    ) -> Result<ExecutionView> {
        self.Node()?.Accept(Caller, Ticket).await
    }
    pub async fn GetExecution(&self, Caller: &Caller, Id: &str) -> Result<ExecutionView> {
        self.Node()?.Get(Caller, Id).await
    }
    pub async fn RenewExecution(&self, Caller: &Caller, Id: &str) -> Result<ExecutionView> {
        self.Node()?.Renew(Caller, Id).await
    }
    pub async fn CancelExecution(&self, Caller: &Caller, Id: &str) -> Result<ExecutionView> {
        self.Node()?.Cancel(Caller, Id).await
    }
}

pub(crate) async fn Assemble(
    Config: &HostConfig,
    Tools: Arc<Tools>,
    Store: &Store,
) -> Result<Option<Arc<ExecutionNode>>> {
    match &Config.ExecutionNode {
        Some(Config) => Ok(Some(
            ExecutionNode::Open(Config.clone(), Tools, Store.clone()).await?,
        )),
        None => Ok(None),
    }
}
