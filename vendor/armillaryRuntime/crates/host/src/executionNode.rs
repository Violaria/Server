//! Execution nodes own tickets and leases, independently of the controller Session.
use crate::*;
use armillaryCore::principals::{Caller, Resource};
use armillaryTools::{NodeCommands, Tools};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionNodeConfig {
    pub id: String,
    pub workspaces: BTreeMap<String, Vec<String>>,
    pub maxConcurrent: usize,
}

impl ExecutionNodeConfig {
    pub(crate) fn validate(&self, config: &HostConfig) -> Result<()> {
        let execution = config.execution.as_ref().ok_or_else(configuration)?;
        if !identifier(&self.id)
            || self.workspaces.is_empty()
            || !(1..=32).contains(&self.maxConcurrent)
            || self.workspaces.iter().any(|(workspace, programs)| {
                !identifier(workspace)
                    || !config.workspaces.contains_key(workspace)
                    || programs.is_empty()
                    || programs
                        .iter()
                        .any(|program| !execution.programs.contains_key(program))
            })
        {
            return Err(configuration());
        }
        Ok(())
    }
}

pub(crate) fn identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    value.len() <= 64
        && bytes
            .next()
            .is_some_and(|first| first.is_ascii_alphanumeric())
        && bytes.all(|entry| entry.is_ascii_alphanumeric() || matches!(entry, b'_' | b'-'))
}

pub(crate) fn now() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

pub(crate) fn checked<T: Serialize>(schema: &str, value: &T) -> Result<()> {
    let raw = armillaryCore::stableJson::toVec(value)
        .map_err(|_| Fault::new("request.invalid", "Could not encode execution request"))?;
    if raw.len() > LIMIT_EXECUTION_REQUEST_BYTES as usize {
        return Err(Fault::new(
            "execution.limit",
            "Execution request exceeds its limit",
        ));
    }
    let value = serde_json::from_slice(&raw)
        .map_err(|_| Fault::new("request.invalid", "Could not decode execution request"))?;
    armillaryProtocol::validate(schema, &value).map_err(|_| {
        Fault::new(
            "request.invalid",
            "Execution request does not match the protocol",
        )
    })
}

fn configuration() -> Fault {
    Fault::new(
        "execution.config",
        "Execution node grants or sandbox configuration are invalid",
    )
}

fn forbidden() -> Fault {
    Fault::new("execution.denied", "Execution is not granted on this node")
}

pub(crate) fn active(state: &ExecutionState) -> bool {
    matches!(state, ExecutionState::Accepted | ExecutionState::Running)
}

pub(crate) struct ExecutionNode {
    config: ExecutionNodeConfig,
    commands: Arc<NodeCommands>,
    store: Store,
    controls: Mutex<BTreeMap<String, CancellationToken>>,
    gate: Arc<Mutex<()>>,
    preparations: Arc<tokio::sync::Semaphore>,
    shutdown: CancellationToken,
    tasks: TaskTracker,
}

struct Dispatch {
    owner: String,
    ticket: ExecutionTicket,
    preview: CommandToolPreview,
    cancellation: CancellationToken,
}

impl ExecutionNode {
    pub(crate) async fn open(
        config: ExecutionNodeConfig,
        tools: Arc<Tools>,
        store: Store,
    ) -> Result<Arc<Self>> {
        store.recoverExecutions().await?;
        Ok(Arc::new(Self {
            preparations: Arc::new(tokio::sync::Semaphore::new(config.maxConcurrent)),
            config,
            commands: Arc::new(NodeCommands::new(tools)?),
            store,
            controls: Mutex::default(),
            gate: Arc::default(),
            shutdown: CancellationToken::new(),
            tasks: TaskTracker::new(),
        }))
    }

    fn authorize(&self, caller: &Caller, workspace: &str) -> Result<()> {
        if !caller.hasScope(&Scope::ExecutionsRun)
            || !caller.allows(Resource::Workspaces, workspace)
            || !self.config.workspaces.contains_key(workspace)
        {
            return Err(forbidden());
        }
        Ok(())
    }

    async fn prepare(
        &self,
        caller: &Caller,
        draft: &ExecutionDraft,
    ) -> Result<ExecutionPreparation> {
        checked("ExecutionDraft", draft)?;
        self.authorize(caller, &draft.workspaceId)?;
        if draft.nodeId != self.config.id
            || !self.config.workspaces[&draft.workspaceId].contains(&draft.command.program)
        {
            return Err(forbidden());
        }
        let slot = self.preparations.clone().try_acquire_owned().map_err(|_| {
            Fault::new(
                "execution.capacity",
                "No command preparation slot is available",
            )
        })?;
        let commands = self.commands.clone();
        let draft = draft.clone();
        let preview = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            commands.prepare(&draft)
        })
        .await
        .map_err(|_| Fault::new("execution.prepare", "Node could not prepare command"))??;
        Ok(ExecutionPreparation {
            nodeId: self.config.id.clone(),
            preview,
            leaseSeconds: LIMIT_EXECUTION_LEASE_SECONDS,
        })
    }

    async fn accept(
        self: &Arc<Self>,
        caller: &Caller,
        ticket: &ExecutionTicket,
    ) -> Result<ExecutionView> {
        checked("ExecutionTicket", ticket)?;
        self.authorize(caller, &ticket.draft.workspaceId)?;
        let fingerprint = armillaryCore::digest(
            &armillaryCore::stableJson::toVec(ticket)
                .map_err(|_| Fault::new("request.invalid", "Could not encode execution ticket"))?,
        );
        if let Some(view) = self
            .store
            .repeatedExecution(caller.owner(), &ticket.id, &fingerprint)
            .await?
        {
            return Ok(view);
        }
        let prepared = self.prepare(caller, &ticket.draft).await?;
        if prepared.preview.digest != ticket.previewDigest {
            return Err(Fault::new(
                "execution.conflict",
                "Approved execution preview has changed",
            ));
        }
        let gate = self.gate.clone().lock_owned().await;
        if let Some(view) = self
            .store
            .repeatedExecution(caller.owner(), &ticket.id, &fingerprint)
            .await?
        {
            return Ok(view);
        }
        if self.shutdown.is_cancelled()
            || self.controls.lock().await.len() >= self.config.maxConcurrent
        {
            return Err(Fault::new(
                "execution.capacity",
                "No execution slot is available",
            ));
        }
        let node = self.clone();
        let owner = caller.owner().to_owned();
        let ticket = ticket.clone();
        // Finish admission even when the HTTP client drops the submission reply.
        self.tasks
            .spawn(async move {
                let _gate = gate;
                let expiresAt = now() + prepared.preview.command.timeoutSeconds * 1000;
                let view = ExecutionView {
                    id: ticket.id.clone(),
                    nodeId: node.config.id.clone(),
                    workspaceId: ticket.draft.workspaceId.clone(),
                    previewDigest: ticket.previewDigest.clone(),
                    state: ExecutionState::Accepted,
                    expiresAt,
                    leaseUntil: (now() + LIMIT_EXECUTION_LEASE_SECONDS * 1000).min(expiresAt),
                    outcome: None,
                    faultCode: None,
                };
                let (view, fresh) = node
                    .store
                    .recordExecution(&owner, &fingerprint, &view)
                    .await?;
                if fresh {
                    node.launch(owner, ticket, prepared.preview).await;
                }
                Ok(view)
            })
            .await
            .map_err(|_| {
                Fault::new(
                    "execution.unavailable",
                    "Node admission task was interrupted",
                )
            })?
    }

    async fn launch(
        self: &Arc<Self>,
        owner: String,
        ticket: ExecutionTicket,
        preview: CommandToolPreview,
    ) {
        let cancellation = self.shutdown.child_token();
        self.controls
            .lock()
            .await
            .insert(ticket.id.clone(), cancellation.clone());
        let dispatch = Dispatch {
            owner,
            ticket,
            preview,
            cancellation,
        };
        let worker = self.clone();
        let manager = self.clone();
        let owner = dispatch.owner.clone();
        let id = dispatch.ticket.id.clone();
        crate::supervision::supervise(
            &self.tasks,
            async move { worker.run(dispatch).await },
            move |exit| async move {
                if let Err(error) = exit.and_then(|inner| inner) {
                    crate::supervision::settled(
                        "Settling node execution",
                        manager
                            .store
                            .updateExecution(&owner, &id, |view| {
                                view.state = ExecutionState::Unresolved;
                                view.faultCode = Some(error.code);
                                Ok(())
                            })
                            .await,
                    );
                }
                manager.controls.lock().await.remove(&id);
            },
        );
    }

    async fn leaseDeadline(&self, owner: &str, id: &str) -> Result<()> {
        loop {
            let view = self.store.executionReceipt(owner, id).await?;
            let remaining = view.leaseUntil.min(view.expiresAt).saturating_sub(now());
            if remaining == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(remaining)).await;
        }
    }

    async fn run(&self, dispatch: Dispatch) -> Result<()> {
        let id = &dispatch.ticket.id;
        let owner = &dispatch.owner;
        self.store
            .updateExecution(owner, id, |view| {
                if view.state != ExecutionState::Accepted {
                    return Err(Fault::new(
                        "execution.conflict",
                        "Execution was already started",
                    ));
                }
                view.state = ExecutionState::Running;
                Ok(())
            })
            .await?;
        let commandToken = CancellationToken::new();
        let execution =
            self.commands
                .invoke(&dispatch.ticket.draft, id, &commandToken, dispatch.preview);
        tokio::pin!(execution);
        let (mut state, mut outcome) = tokio::select! {
            biased;
            result = &mut execution => {
                let outcome = result?;
                let state = if dispatch.cancellation.is_cancelled() && outcome.isError { ExecutionState::Cancelled }
                    else if outcome.isError { ExecutionState::Failed } else { ExecutionState::Completed };
                (state, Some(outcome))
            }
            _ = dispatch.cancellation.cancelled() => (ExecutionState::Cancelled, None),
            expiry = self.leaseDeadline(owner, id) => {
                expiry?;
                (ExecutionState::Expired, None)
            }
        };
        if outcome.is_none() {
            commandToken.cancel();
            let result = tokio::time::timeout(Duration::from_secs(4), &mut execution)
                .await
                .map_err(|_| {
                    Fault::new(
                        "execution.interrupted",
                        "Sandbox termination did not settle",
                    )
                })?;
            match result {
                Ok(value) if !value.isError => {
                    state = ExecutionState::Completed;
                    outcome = Some(value);
                }
                Ok(_) => {}
                Err(error) if error.code == "run.cancelled" => {}
                Err(error) => return Err(error),
            }
        }
        self.store
            .updateExecution(owner, id, |view| {
                view.state = state;
                view.outcome = outcome;
                Ok(())
            })
            .await?;
        Ok(())
    }

    async fn get(&self, caller: &Caller, id: &str) -> Result<ExecutionView> {
        if !caller.hasScope(&Scope::ExecutionsRun) {
            return Err(forbidden());
        }
        let view = self.store.executionReceipt(caller.owner(), id).await?;
        self.authorize(caller, &view.workspaceId)?;
        Ok(view)
    }

    async fn renew(&self, caller: &Caller, id: &str) -> Result<ExecutionView> {
        self.get(caller, id).await?;
        self.store
            .updateExecution(caller.owner(), id, |view| {
                let clock = now();
                if active(&view.state) && clock < view.leaseUntil && clock < view.expiresAt {
                    view.leaseUntil =
                        (clock + LIMIT_EXECUTION_LEASE_SECONDS * 1000).min(view.expiresAt);
                }
                Ok(())
            })
            .await
    }

    async fn cancel(&self, caller: &Caller, id: &str) -> Result<ExecutionView> {
        let _gate = self.gate.lock().await;
        let view = self.get(caller, id).await?;
        if let Some(token) = self.controls.lock().await.get(id) {
            token.cancel();
        }
        Ok(view)
    }

    pub(crate) async fn stop(&self) {
        {
            let _gate = self.gate.lock().await;
            self.shutdown.cancel();
            self.tasks.close();
        }
        if tokio::time::timeout(Duration::from_secs(5), self.tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Execution node shutdown deadline reached");
        }
    }
}

impl Host {
    fn node(&self) -> Result<&Arc<ExecutionNode>> {
        self.executionNode
            .as_ref()
            .ok_or_else(|| Fault::new("execution.disabled", "This Host has no execution node"))
    }

    pub async fn prepareExecution(
        &self,
        caller: &Caller,
        draft: &ExecutionDraft,
    ) -> Result<ExecutionPreparation> {
        self.node()?.prepare(caller, draft).await
    }
    pub async fn acceptExecution(
        &self,
        caller: &Caller,
        ticket: &ExecutionTicket,
    ) -> Result<ExecutionView> {
        self.node()?.accept(caller, ticket).await
    }
    pub async fn getExecution(&self, caller: &Caller, id: &str) -> Result<ExecutionView> {
        self.node()?.get(caller, id).await
    }
    pub async fn renewExecution(&self, caller: &Caller, id: &str) -> Result<ExecutionView> {
        self.node()?.renew(caller, id).await
    }
    pub async fn cancelExecution(&self, caller: &Caller, id: &str) -> Result<ExecutionView> {
        self.node()?.cancel(caller, id).await
    }
}

pub(crate) async fn assemble(
    config: &HostConfig,
    tools: Arc<Tools>,
    store: &Store,
) -> Result<Option<Arc<ExecutionNode>>> {
    match &config.executionNode {
        Some(config) => Ok(Some(
            ExecutionNode::open(config.clone(), tools, store.clone()).await?,
        )),
        None => Ok(None),
    }
}
