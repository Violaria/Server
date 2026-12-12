use ArmillaryServerPorts::Workflow::*;
pub struct Escapement;
#[async_trait]
impl WorkflowExecutor for Escapement {
    async fn Execute(
        &self,
        Registry: &Registry,
        Context: &SessionContext,
        WorkflowId: &str,
        Definition: &WorkflowDefinition,
        Input: &Value,
        Journal: Arc<dyn WorkflowJournal>,
    ) -> Result<Value> {
        let Plan = Registry.Plan(Definition, &Context.Snapshot)?;
        Plan.ValidateCheckpoints(Registry, &Journal.Steps().await?)?;
        let Result = Execute(
            Registry.clone(),
            Plan,
            Context.clone(),
            WorkflowId.into(),
            Definition.clone(),
            Input.clone(),
            Journal.clone(),
        )
        .await;
        if Result.is_err() {
            // Every node task has ended. A step is still running only because its
            // final state could not be committed; the storage fault outranks the
            // workflow's own error because the owner cannot resume until it clears.
            Journal.InterruptRunning().await?;
        }
        Result
    }
}
use super::*;
use futures_util::{FutureExt, future::BoxFuture};
use tokio::{sync::Semaphore, time::Instant};
mod Loops;
mod Retries;
mod Wakeups;

struct Runner {
    Registry: Registry,
    Plan: CompositionPlan,
    Slots: Arc<Semaphore>,
    WorkflowId: String,
    Journal: Arc<dyn WorkflowJournal>,
}
pub(super) async fn Execute(
    Registry: Registry,
    Plan: CompositionPlan,
    Context: SessionContext,
    WorkflowId: String,
    Definition: WorkflowDefinition,
    Input: Value,
    Journal: Arc<dyn WorkflowJournal>,
) -> Result<Value> {
    let Deadline = Instant::now() + std::time::Duration::from_secs(Definition.TimeoutSeconds);
    Arc::new(Runner {
        Registry,
        Plan,
        Slots: Arc::new(Semaphore::new(Definition.MaxConcurrent as usize)),
        WorkflowId,
        Journal,
    })
    .Scope(Context, Definition, Input, String::new(), Deadline)
    .await
}
/// Decides whether a ready node is skipped by its condition and evaluates its input.
fn NodeArguments(
    Node: &WorkflowNode,
    Input: &Value,
    Outputs: &BTreeMap<String, Value>,
) -> Result<(bool, Value)> {
    let Skip = match &Node.When {
        None => false,
        Some(Condition) => !Evaluate(Condition, Input, Outputs)?
            .as_bool()
            .ok_or_else(|| {
                Fault::New("Workflow.Condition", "Condition must resolve to a boolean")
            })?,
    };
    Ok((
        Skip,
        if Skip {
            Value::Null
        } else {
            Evaluate(&Node.Input, Input, Outputs)?
        },
    ))
}
impl Runner {
    /// Rebuilds the outputs of the steps this scope already finished from the journal.
    async fn RestoredOutputs(&self, Prefix: &str) -> Result<BTreeMap<String, Value>> {
        let mut Outputs = BTreeMap::new();
        for Step in self.Journal.Steps().await? {
            let Path = StepPath(&Step);
            let ScopePrefix = if Prefix.is_empty() {
                String::new()
            } else {
                format!("{Prefix}/")
            };
            let Some(Local) = Path
                .strip_prefix(&ScopePrefix)
                .filter(|Rest| !Rest.contains('/'))
            else {
                continue;
            };
            match Step.State {
                WorkflowStepState::Completed => {
                    Outputs.insert(
                        Local.to_string(),
                        Step.Output.ok_or_else(|| {
                            Fault::New("Workflow.Checkpoint", "Completed step lacks output")
                        })?,
                    );
                }
                WorkflowStepState::Skipped => {
                    Outputs.insert(Local.to_string(), Value::Null);
                }
                WorkflowStepState::Running => {
                    return Err(Fault::New("Workflow.Busy", "A step is already running"));
                }
                _ => {}
            }
        }
        Ok(Outputs)
    }
    /// Evaluates the output of a scope whose nodes all finished and checks it against its schema.
    fn ScopeOutput(
        &self,
        Definition: &WorkflowDefinition,
        Input: &Value,
        Outputs: &BTreeMap<String, Value>,
    ) -> Result<Value> {
        let Value = Evaluate(&Definition.Output, Input, Outputs)?;
        self.Registry
            .Schema(&Definition.OutputSchema)?
            .validate(&Value)
            .map_err(|Error| Diagnostic("Workflow.Output", Error))?;
        Ok(Value)
    }
    fn Scope(
        self: Arc<Self>,
        mut Session: SessionContext,
        Definition: WorkflowDefinition,
        Input: Value,
        Prefix: String,
        ParentDeadline: Instant,
    ) -> BoxFuture<'static, Result<Value>> {
        Box::pin(async move {
            let Graph = self
                .Registry
                .Validate(&Definition, Some(&Session.Snapshot))?;
            Bounded(&Input)?;
            self.Registry
                .Schema(&Definition.InputSchema)?
                .validate(&Input)
                .map_err(|Error| Diagnostic("Workflow.Input", Error))?;

            let Control = Arc::new(Session.Control.Child());
            Session.Control = Control.clone();
            let mut Outputs = self.RestoredOutputs(&Prefix).await?;
            // A completed scope only reconstructs a known result; its elapsed deadline
            // must not invalidate earlier completed foreach items during later wakeups.
            if Outputs.len() == Definition.Nodes.len() {
                return self.ScopeOutput(&Definition, &Input, &Outputs);
            }
            let Remaining = self
                .Journal
                .ScopeRemaining(&Prefix, Definition.TimeoutSeconds)
                .await?;
            let Deadline = ParentDeadline.min(Instant::now() + Remaining);
            let mut Running = tokio::task::JoinSet::new();
            let mut Scheduled = BTreeSet::new();
            let mut Parked = BTreeSet::new();
            let mut Failure = None;
            // The scope sleeps until something it reads can differ: a node ends,
            // readiness changes, its owner cancels or its deadline arrives.
            let mut Readiness = self.Journal.Watch().await?;
            loop {
                let Wake = if Failure.is_none() && !Parked.is_empty() {
                    match self.WakeParked(&Prefix, &mut Parked, &mut Scheduled).await {
                        Ok(Wake) => Wake,
                        Err(Error) => {
                            Failure = Some(Error);
                            None
                        }
                    }
                } else {
                    None
                };
                if Failure.is_none() {
                    if Control.Cancel.is_cancelled() {
                        Failure = Some(Fault::Cancelled());
                    } else if Instant::now() >= Deadline {
                        Failure = Some(Fault::New(
                            "Workflow.Timeout",
                            "Workflow execution deadline reached",
                        ));
                        Control.Cancel.cancel();
                    }
                }
                if Failure.is_none() {
                    match self.Journal.Ready().await {
                        Err(Error) => {
                            Failure = Some(Error);
                            Control.Cancel.cancel();
                        }
                        Ok(false) => {}
                        Ok(true) => {
                            for Node in &Definition.Nodes {
                                if Running.len() >= Definition.MaxConcurrent as usize {
                                    break;
                                }
                                if Outputs.contains_key(&Node.Id)
                                    || Scheduled.contains(&Node.Id)
                                    || !Graph.Dependencies[&Node.Id]
                                        .iter()
                                        .all(|Id| Outputs.contains_key(Id))
                                {
                                    continue;
                                }
                                let (Skip, Args) = match NodeArguments(Node, &Input, &Outputs) {
                                    Ok(Value) => Value,
                                    Err(Error) => {
                                        Failure = Some(Error);
                                        break;
                                    }
                                };
                                let Path = match Join(&Prefix, &Node.Id) {
                                    Ok(Path) => Path,
                                    Err(Error) => {
                                        Failure = Some(Error);
                                        break;
                                    }
                                };
                                let Step = match self.Journal.Begin(&Path, Node, &Args, Skip).await
                                {
                                    Ok(Value) => Value,
                                    Err(Error) if Error.Code == "Workflow.Paused" => break,
                                    Err(Error) if Error.Code == "Workflow.Waiting" => {
                                        Scheduled.insert(Node.Id.clone());
                                        Parked.insert(Node.Id.clone());
                                        continue;
                                    }
                                    Err(Error) => {
                                        Failure = Some(Error);
                                        break;
                                    }
                                };
                                if Skip {
                                    Outputs.insert(Node.Id.clone(), Value::Null);
                                    continue;
                                }
                                Scheduled.insert(Node.Id.clone());
                                let Runner = self.clone();
                                let Session = Session.clone();
                                let Node = Node.clone();
                                Running.spawn(async move {
                                    Runner
                                        .Node(Session, Node, Path, Args, Step.Attempt, Deadline)
                                        .await
                                });
                            }
                        }
                    }
                }
                if Failure.is_some() {
                    Control.Cancel.cancel();
                }
                if Running.is_empty() {
                    if let Some(Error) = Failure {
                        return Err(Error);
                    }
                    if Outputs.len() == Definition.Nodes.len() {
                        return self.ScopeOutput(&Definition, &Input, &Outputs);
                    }
                    if !Parked.is_empty() {
                        return Err(Fault::New("Workflow.Waiting", "Workflow has durable waits"));
                    }
                    // Paused: nothing runs and nothing may be dispatched.
                    tokio::select! {
                        _ = Readiness.Changed() => {}
                        _ = Control.Cancel.cancelled() => {}
                        _ = tokio::time::sleep_until(Deadline) => {}
                    }
                } else {
                    // A failed sibling never ends this loop early: dropping the set would
                    // abort node tasks between an effect and its recorded result.
                    tokio::select! {
                        Finished = Running.join_next() => match Finished {
                            Some(Ok((Id, Ok(Value)))) => {
                                Scheduled.remove(&Id);
                                Outputs.insert(Id, Value);
                            }
                            Some(Ok((Id, Err(Error)))) if Error.Code == "Workflow.Waiting" => {
                                Parked.insert(Id);
                            }
                            Some(Ok((Id, Err(Error)))) => {
                                Scheduled.remove(&Id);
                                Failure.get_or_insert(Error);
                            }
                            Some(Err(Error)) => {
                                Failure.get_or_insert(Diagnostic("Workflow.Task", Error));
                            }
                            None => {}
                        },
                        // After a failure only the remaining nodes are awaited.
                        _ = Readiness.Changed(), if Failure.is_none() => {}
                        _ = Control.Cancel.cancelled(), if Failure.is_none() => {}
                        _ = tokio::time::sleep_until(Deadline), if Failure.is_none() => {}
                        _ = tokio::time::sleep_until(Wake.unwrap_or(Deadline)), if Failure.is_none() && Wake.is_some() => {}
                    }
                }
            }
        })
    }
    /// Runs one reserved attempt and commits its final state. The step outcome
    /// is the committed one: a result that could not be recorded fails the scope.
    async fn Node(
        self: Arc<Self>,
        Session: SessionContext,
        Node: WorkflowNode,
        Path: String,
        Input: Value,
        Attempt: u64,
        ParentDeadline: Instant,
    ) -> (String, Result<Value>) {
        let Result = self
            .clone()
            .Attempt(
                Session.clone(),
                &Node,
                &Path,
                Input,
                Attempt,
                ParentDeadline,
            )
            .await;
        if let Err(Failure) = &Result {
            match self
                .RetryFailure(&Session, &Node, &Path, Attempt, ParentDeadline, Failure)
                .await
            {
                Ok(true) => {
                    return (
                        Node.Id,
                        Err(Fault::New("Workflow.Waiting", "Retry wakeup is durable")),
                    );
                }
                Ok(false) => {}
                // The retry decision did not commit, so no retry is pending.
                // The step keeps its own failure; the rejected retry stays
                // observable on it. A store that cannot record the failure
                // either reports that error instead.
                Err(Error) => {
                    let Failure = Failure.clone().Param("RetryRejected", Error.Code.clone());
                    let Recorded = self
                        .Journal
                        .Finish(&Path, Attempt, &Err(Failure.clone()))
                        .await;
                    return (Node.Id, Recorded.and(Err(Failure)));
                }
            }
        }
        let Recorded = self.Journal.Finish(&Path, Attempt, &Result).await;
        (Node.Id, Recorded.and(Result))
    }
    async fn Attempt(
        self: Arc<Self>,
        mut Session: SessionContext,
        Node: &WorkflowNode,
        Path: &str,
        Input: Value,
        Attempt: u64,
        ParentDeadline: Instant,
    ) -> Result<Value> {
        let (Executor, Effect) = self.Registry.NodeExecutor(&Node.Kind)?;
        let Resolved = self.Registry.Resolve(Node)?;
        let Composition = Executor.Composition(&Node.Config)?;
        let Control = Arc::new(Session.Control.Child());
        Session.Control = Control.clone();
        let Remaining = self.Journal.Remaining(Path, Node.TimeoutSeconds).await?;
        let Deadline = ParentDeadline.min(Instant::now() + Remaining);
        let Context = NodeContext {
            Session: Session.clone(),
            WorkflowId: self.WorkflowId.clone(),
            NodeId: Node.Id.clone(),
            StepPath: Path.to_owned(),
            Attempt,
            Deadline,
        };
        // Containers drain their children and effect executors settle their own
        // journal before returning, so both are awaited after cancellation.
        let Drains = Composition.is_some() || Effect != SideEffect::None;
        // End the operation's lifetime before acquiring journal resources. A
        // cancelled read-only future can still own a pending database write.
        let Operation = async {
            self.Registry
                .Schema(&Resolved.InputSchema)?
                .validate(&Input)
                .map_err(|Error| Diagnostic("Workflow.NodeInput", Error))?;
            let Value = match Composition {
                None => {
                    // Containers never acquire these permits. All descendant leaves share them.
                    let _Permit = tokio::select! {
                        Permit=self.Slots.clone().acquire_owned()=>Permit.map_err(|_|Fault::New("Workflow.Stopping","Workflow scheduler stopped"))?,
                        _=Control.Cancel.cancelled()=>return Err(Fault::Cancelled())
                    };
                    Executor.Execute(&Context, &Node.Config, &Input).await?
                }
                Some(Composition::Subflow { Workflow }) => {
                    let Child = self
                        .Plan
                        .Bindings
                        .get(&Workflow)
                        .ok_or_else(|| {
                            Fault::New(
                                "Workflow.NotBound",
                                "Child workflow is absent from the approved plan",
                            )
                        })?
                        .clone();
                    self.clone()
                        .Scope(
                            Session.clone(),
                            Child,
                            Input.clone(),
                            Path.to_owned(),
                            Deadline,
                        )
                        .await?
                }
                Some(Composition::ForEach { Workflow, MaxItems }) => {
                    let Items = Input
                        .as_array()
                        .filter(|Items| Items.len() <= MaxItems as usize)
                        .ok_or_else(|| {
                            Fault::New(
                                "Workflow.Items",
                                "Collection input exceeds its item limit or is not an array",
                            )
                        })?;
                    let Child = self
                        .Plan
                        .Bindings
                        .get(&Workflow)
                        .ok_or_else(|| {
                            Fault::New(
                                "Workflow.NotBound",
                                "Child workflow is absent from the approved plan",
                            )
                        })?
                        .clone();
                    let mut Outputs = Vec::new();
                    let mut Bytes = 2;
                    for (Index, Item) in Items.iter().enumerate() {
                        if Control.Cancel.is_cancelled() {
                            return Err(Fault::Cancelled());
                        }
                        let Value = self
                            .clone()
                            .Scope(
                                Session.clone(),
                                Child.clone(),
                                Item.clone(),
                                Join(Path, &Index.to_string())?,
                                Deadline,
                            )
                            .await?;
                        Bytes += crate::StableJson::ToVec(&Value).expect("JSON").len()
                            + usize::from(Index > 0);
                        if Bytes > ValueLimit {
                            return Err(Fault::New(
                                "Workflow.ValueLimit",
                                format!(
                                    "Collection result exceeds {}",
                                    crate::Limits::ByteSize(ValueLimit)
                                ),
                            ));
                        }
                        Outputs.push(Value);
                    }
                    Value::Array(Outputs)
                }
                Some(Composition::Loop {
                    Workflow,
                    MaxIterations,
                    StateSchema,
                }) => {
                    let Child = self
                        .Plan
                        .Bindings
                        .get(&Workflow)
                        .ok_or_else(|| {
                            Fault::New(
                                "Workflow.NotBound",
                                "Loop body is absent from the approved plan",
                            )
                        })?
                        .clone();
                    self.clone()
                        .Feedback(&Context, Child, Input.clone(), StateSchema, MaxIterations)
                        .await?
                }
            };
            Bounded(&Value)?;
            self.Registry
                .Schema(&Resolved.OutputSchema)?
                .validate(&Value)
                .map_err(|Error| Diagnostic("Workflow.NodeOutput", Error))?;
            Ok(Value)
        };
        let Operation = std::panic::AssertUnwindSafe(Operation).catch_unwind();
        tokio::pin!(Operation);
        let Settled = |Result: std::thread::Result<Result<Value>>| {
            // A panic of the node executor becomes the fault of its step.
            Result.unwrap_or_else(|_| {
                Err(Fault::New(
                    "Workflow.ExecutorPanic",
                    "Node executor panicked",
                ))
            })
        };
        // A drained operation that returns a value did complete: its effect and
        // output are facts, whatever interrupted the wait. Only an operation
        // that ended without a value takes the interrupting fault.
        tokio::select! {
            Result = &mut Operation => Settled(Result),
            _ = Control.Cancel.cancelled() => {
                let Interrupted = Fault::Cancelled();
                if Drains {
                    Settled(Operation.await).map_err(|_| Interrupted)
                } else {
                    Err(Interrupted)
                }
            }
            _ = tokio::time::sleep_until(Deadline) => {
                Control.Cancel.cancel();
                let Interrupted = Fault::New("Workflow.StepTimeout", "Step deadline reached");
                if Drains {
                    Settled(Operation.await).map_err(|_| Interrupted)
                } else {
                    Err(Interrupted)
                }
            }
        }
    }
}
