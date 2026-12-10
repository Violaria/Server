use super::WorkflowComposition::join;
use super::*;
use futures_util::{FutureExt, future::BoxFuture};
use tokio::{sync::Semaphore, time::Instant};
mod Loops;
mod Retries;
mod Wakeups;

struct Runner {
    registry: Registry,
    plan: CompositionPlan,
    slots: Arc<Semaphore>,
    workflowId: String,
    journal: Arc<dyn WorkflowJournal>,
}
pub(super) async fn execute(
    registry: Registry,
    plan: CompositionPlan,
    context: SessionContext,
    workflowId: String,
    definition: WorkflowDefinition,
    input: Value,
    journal: Arc<dyn WorkflowJournal>,
) -> Result<Value> {
    let deadline = Instant::now() + std::time::Duration::from_secs(definition.timeoutSeconds);
    Arc::new(Runner {
        registry,
        plan,
        slots: Arc::new(Semaphore::new(definition.maxConcurrent as usize)),
        workflowId,
        journal,
    })
    .scope(context, definition, input, String::new(), deadline)
    .await
}
/// Decides whether a ready node is skipped by its condition and evaluates its input.
fn nodeArguments(
    node: &WorkflowNode,
    input: &Value,
    outputs: &BTreeMap<String, Value>,
) -> Result<(bool, Value)> {
    let skip = match &node.when {
        None => false,
        Some(condition) => !evaluate(condition, input, outputs)?
            .as_bool()
            .ok_or_else(|| {
                Fault::new("workflow.condition", "Condition must resolve to a boolean")
            })?,
    };
    Ok((
        skip,
        if skip {
            Value::Null
        } else {
            evaluate(&node.input, input, outputs)?
        },
    ))
}
impl Runner {
    /// Rebuilds the outputs of the steps this scope already finished from the journal.
    async fn restoredOutputs(&self, prefix: &str) -> Result<BTreeMap<String, Value>> {
        let mut outputs = BTreeMap::new();
        for step in self.journal.steps().await? {
            let path = stepPath(&step);
            let scopePrefix = if prefix.is_empty() {
                String::new()
            } else {
                format!("{prefix}/")
            };
            let Some(local) = path
                .strip_prefix(&scopePrefix)
                .filter(|rest| !rest.contains('/'))
            else {
                continue;
            };
            match step.state {
                WorkflowStepState::Completed => {
                    outputs.insert(
                        local.to_string(),
                        step.output.ok_or_else(|| {
                            Fault::new("workflow.checkpoint", "Completed step lacks output")
                        })?,
                    );
                }
                WorkflowStepState::Skipped => {
                    outputs.insert(local.to_string(), Value::Null);
                }
                WorkflowStepState::Running => {
                    return Err(Fault::new("workflow.busy", "A step is already running"));
                }
                _ => {}
            }
        }
        Ok(outputs)
    }
    /// Evaluates the output of a scope whose nodes all finished and checks it against its schema.
    fn scopeOutput(
        &self,
        definition: &WorkflowDefinition,
        input: &Value,
        outputs: &BTreeMap<String, Value>,
    ) -> Result<Value> {
        let value = evaluate(&definition.output, input, outputs)?;
        self.registry
            .schema(&definition.outputSchema)?
            .validate(&value)
            .map_err(|error| diagnostic("workflow.output", error))?;
        Ok(value)
    }
    fn scope(
        self: Arc<Self>,
        mut session: SessionContext,
        definition: WorkflowDefinition,
        input: Value,
        prefix: String,
        parentDeadline: Instant,
    ) -> BoxFuture<'static, Result<Value>> {
        Box::pin(async move {
            let graph = self
                .registry
                .validate(&definition, Some(&session.snapshot))?;
            bounded(&input)?;
            self.registry
                .schema(&definition.inputSchema)?
                .validate(&input)
                .map_err(|error| diagnostic("workflow.input", error))?;

            let control = Arc::new(Control {
                cancel: session.control.cancel.child_token(),
                ..Control::default()
            });
            session.control = control.clone();
            let mut outputs = self.restoredOutputs(&prefix).await?;
            // A completed scope only reconstructs a known result; its elapsed deadline
            // must not invalidate earlier completed foreach items during later wakeups.
            if outputs.len() == definition.nodes.len() {
                return self.scopeOutput(&definition, &input, &outputs);
            }
            let remaining = self
                .journal
                .scopeRemaining(&prefix, definition.timeoutSeconds)
                .await?;
            let deadline = parentDeadline.min(Instant::now() + remaining);
            let mut running = tokio::task::JoinSet::new();
            let mut scheduled = BTreeSet::new();
            let mut parked = BTreeSet::new();
            let mut failure = None;
            // The scope sleeps until something it reads can differ: a node ends,
            // readiness changes, its owner cancels or its deadline arrives.
            let mut readiness = self.journal.watch().await?;
            loop {
                let wake = if failure.is_none() && !parked.is_empty() {
                    match self.wakeParked(&prefix, &mut parked, &mut scheduled).await {
                        Ok(wake) => wake,
                        Err(error) => {
                            failure = Some(error);
                            None
                        }
                    }
                } else {
                    None
                };
                if failure.is_none() {
                    if control.cancel.is_cancelled() {
                        failure = Some(Fault::cancelled());
                    } else if Instant::now() >= deadline {
                        failure = Some(Fault::new(
                            "workflow.timeout",
                            "Workflow execution deadline reached",
                        ));
                        control.cancel.cancel();
                    }
                }
                if failure.is_none() {
                    match self.journal.ready().await {
                        Err(error) => {
                            failure = Some(error);
                            control.cancel.cancel();
                        }
                        Ok(false) => {}
                        Ok(true) => {
                            for node in &definition.nodes {
                                if running.len() >= definition.maxConcurrent as usize {
                                    break;
                                }
                                if outputs.contains_key(&node.id)
                                    || scheduled.contains(&node.id)
                                    || !graph.dependencies[&node.id]
                                        .iter()
                                        .all(|id| outputs.contains_key(id))
                                {
                                    continue;
                                }
                                let (skip, args) = match nodeArguments(node, &input, &outputs) {
                                    Ok(value) => value,
                                    Err(error) => {
                                        failure = Some(error);
                                        break;
                                    }
                                };
                                let path = match join(&prefix, &node.id) {
                                    Ok(path) => path,
                                    Err(error) => {
                                        failure = Some(error);
                                        break;
                                    }
                                };
                                let step = match self.journal.begin(&path, node, &args, skip).await
                                {
                                    Ok(value) => value,
                                    Err(error) if error.code == "workflow.paused" => break,
                                    Err(error) if error.code == "workflow.waiting" => {
                                        scheduled.insert(node.id.clone());
                                        parked.insert(node.id.clone());
                                        continue;
                                    }
                                    Err(error) => {
                                        failure = Some(error);
                                        break;
                                    }
                                };
                                if skip {
                                    outputs.insert(node.id.clone(), Value::Null);
                                    continue;
                                }
                                scheduled.insert(node.id.clone());
                                let runner = self.clone();
                                let session = session.clone();
                                let node = node.clone();
                                running.spawn(async move {
                                    runner
                                        .node(session, node, path, args, step.attempt, deadline)
                                        .await
                                });
                            }
                        }
                    }
                }
                if failure.is_some() {
                    control.cancel.cancel();
                }
                if running.is_empty() {
                    if let Some(error) = failure {
                        return Err(error);
                    }
                    if outputs.len() == definition.nodes.len() {
                        return self.scopeOutput(&definition, &input, &outputs);
                    }
                    if !parked.is_empty() {
                        return Err(Fault::new("workflow.waiting", "Workflow has durable waits"));
                    }
                    // Paused: nothing runs and nothing may be dispatched.
                    tokio::select! {
                        _ = readiness.changed() => {}
                        _ = control.cancel.cancelled() => {}
                        _ = tokio::time::sleep_until(deadline) => {}
                    }
                } else {
                    // A failed sibling never ends this loop early: dropping the set would
                    // abort node tasks between an effect and its recorded result.
                    tokio::select! {
                        finished = running.join_next() => match finished {
                            Some(Ok((id, Ok(value)))) => {
                                scheduled.remove(&id);
                                outputs.insert(id, value);
                            }
                            Some(Ok((id, Err(error)))) if error.code == "workflow.waiting" => {
                                parked.insert(id);
                            }
                            Some(Ok((id, Err(error)))) => {
                                scheduled.remove(&id);
                                failure.get_or_insert(error);
                            }
                            Some(Err(error)) => {
                                failure.get_or_insert(diagnostic("workflow.task", error));
                            }
                            None => {}
                        },
                        // After a failure only the remaining nodes are awaited.
                        _ = readiness.changed(), if failure.is_none() => {}
                        _ = control.cancel.cancelled(), if failure.is_none() => {}
                        _ = tokio::time::sleep_until(deadline), if failure.is_none() => {}
                        _ = tokio::time::sleep_until(wake.unwrap_or(deadline)), if failure.is_none() && wake.is_some() => {}
                    }
                }
            }
        })
    }
    /// Runs one reserved attempt and commits its final state. The step outcome
    /// is the committed one: a result that could not be recorded fails the scope.
    async fn node(
        self: Arc<Self>,
        session: SessionContext,
        node: WorkflowNode,
        path: String,
        input: Value,
        attempt: u64,
        parentDeadline: Instant,
    ) -> (String, Result<Value>) {
        let result = self
            .clone()
            .attempt(
                session.clone(),
                &node,
                &path,
                input,
                attempt,
                parentDeadline,
            )
            .await;
        if let Err(failure) = &result {
            match self
                .retryFailure(&session, &node, &path, attempt, parentDeadline, failure)
                .await
            {
                Ok(true) => {
                    return (
                        node.id,
                        Err(Fault::new("workflow.waiting", "Retry wakeup is durable")),
                    );
                }
                Ok(false) => {}
                // The retry decision did not commit, so no retry is pending.
                // The step keeps its own failure; the rejected retry stays
                // observable on it. A store that cannot record the failure
                // either reports that error instead.
                Err(error) => {
                    let failure = failure.clone().param("retryRejected", error.code.clone());
                    let recorded = self
                        .journal
                        .finish(&path, attempt, &Err(failure.clone()))
                        .await;
                    return (node.id, recorded.and(Err(failure)));
                }
            }
        }
        let recorded = self.journal.finish(&path, attempt, &result).await;
        (node.id, recorded.and(result))
    }
    async fn attempt(
        self: Arc<Self>,
        mut session: SessionContext,
        node: &WorkflowNode,
        path: &str,
        input: Value,
        attempt: u64,
        parentDeadline: Instant,
    ) -> Result<Value> {
        let entry = self.registry.entry(&node.kind)?.clone();
        let resolved = self.registry.resolve(node)?;
        let composition = entry.executor.composition(&node.config)?;
        let control = Arc::new(Control {
            cancel: session.control.cancel.child_token(),
            ..Control::default()
        });
        session.control = control.clone();
        let remaining = self.journal.remaining(path, node.timeoutSeconds).await?;
        let deadline = parentDeadline.min(Instant::now() + remaining);
        let context = NodeContext {
            session: session.clone(),
            workflowId: self.workflowId.clone(),
            nodeId: node.id.clone(),
            stepPath: path.to_owned(),
            attempt,
            deadline,
        };
        // Containers drain their children and effect executors settle their own
        // journal before returning, so both are awaited after cancellation.
        let drains = composition.is_some() || entry.spec.sideEffect != SideEffect::None;
        // End the operation's lifetime before acquiring journal resources. A
        // cancelled read-only future can still own a pending database write.
        let operation = async {
            self.registry
                .schema(&resolved.inputSchema)?
                .validate(&input)
                .map_err(|error| diagnostic("workflow.nodeInput", error))?;
            let value = match composition {
                None => {
                    // Containers never acquire these permits. All descendant leaves share them.
                    let _permit = tokio::select! {
                        permit=self.slots.clone().acquire_owned()=>permit.map_err(|_|Fault::new("workflow.stopping","Workflow scheduler stopped"))?,
                        _=control.cancel.cancelled()=>return Err(Fault::cancelled())
                    };
                    entry
                        .executor
                        .execute(&context, &node.config, &input)
                        .await?
                }
                Some(Composition::Subflow { workflow }) => {
                    let child = self
                        .plan
                        .bindings
                        .get(&workflow)
                        .ok_or_else(|| {
                            Fault::new(
                                "workflow.notBound",
                                "Child workflow is absent from the approved plan",
                            )
                        })?
                        .clone();
                    self.clone()
                        .scope(
                            session.clone(),
                            child,
                            input.clone(),
                            path.to_owned(),
                            deadline,
                        )
                        .await?
                }
                Some(Composition::ForEach { workflow, maxItems }) => {
                    let items = input
                        .as_array()
                        .filter(|items| items.len() <= maxItems as usize)
                        .ok_or_else(|| {
                            Fault::new(
                                "workflow.items",
                                "Collection input exceeds its item limit or is not an array",
                            )
                        })?;
                    let child = self
                        .plan
                        .bindings
                        .get(&workflow)
                        .ok_or_else(|| {
                            Fault::new(
                                "workflow.notBound",
                                "Child workflow is absent from the approved plan",
                            )
                        })?
                        .clone();
                    let mut outputs = Vec::new();
                    let mut bytes = 2;
                    for (index, item) in items.iter().enumerate() {
                        if control.cancel.is_cancelled() {
                            return Err(Fault::cancelled());
                        }
                        let value = self
                            .clone()
                            .scope(
                                session.clone(),
                                child.clone(),
                                item.clone(),
                                join(path, &index.to_string())?,
                                deadline,
                            )
                            .await?;
                        bytes += crate::StableJson::toVec(&value).expect("JSON").len()
                            + usize::from(index > 0);
                        if bytes > VALUE_LIMIT {
                            return Err(Fault::new(
                                "workflow.valueLimit",
                                format!(
                                    "Collection result exceeds {}",
                                    crate::Limits::byteSize(VALUE_LIMIT)
                                ),
                            ));
                        }
                        outputs.push(value);
                    }
                    Value::Array(outputs)
                }
                Some(Composition::Loop {
                    workflow,
                    maxIterations,
                    stateSchema,
                }) => {
                    let child = self
                        .plan
                        .bindings
                        .get(&workflow)
                        .ok_or_else(|| {
                            Fault::new(
                                "workflow.notBound",
                                "Loop body is absent from the approved plan",
                            )
                        })?
                        .clone();
                    self.clone()
                        .feedback(&context, child, input.clone(), stateSchema, maxIterations)
                        .await?
                }
            };
            bounded(&value)?;
            self.registry
                .schema(&resolved.outputSchema)?
                .validate(&value)
                .map_err(|error| diagnostic("workflow.nodeOutput", error))?;
            Ok(value)
        };
        let operation = std::panic::AssertUnwindSafe(operation).catch_unwind();
        tokio::pin!(operation);
        let settled = |result: std::thread::Result<Result<Value>>| {
            // A panic of the node executor becomes the fault of its step.
            result.unwrap_or_else(|_| {
                Err(Fault::new(
                    "workflow.executorPanic",
                    "Node executor panicked",
                ))
            })
        };
        // A drained operation that returns a value did complete: its effect and
        // output are facts, whatever interrupted the wait. Only an operation
        // that ended without a value takes the interrupting fault.
        tokio::select! {
            result = &mut operation => settled(result),
            _ = control.cancel.cancelled() => {
                let interrupted = Fault::cancelled();
                if drains {
                    settled(operation.await).map_err(|_| interrupted)
                } else {
                    Err(interrupted)
                }
            }
            _ = tokio::time::sleep_until(deadline) => {
                control.cancel.cancel();
                let interrupted = Fault::new("workflow.stepTimeout", "Step deadline reached");
                if drains {
                    settled(operation.await).map_err(|_| interrupted)
                } else {
                    Err(interrupted)
                }
            }
        }
    }
}
