use super::*;

/// A composition describes structure; the scheduler retains ownership of execution.
#[derive(Clone, Debug)]
pub enum Composition {
    Subflow {
        workflow: String,
    },
    ForEach {
        workflow: String,
        maxItems: u64,
    },
    Loop {
        workflow: String,
        maxIterations: u64,
        stateSchema: Value,
    },
}
impl Composition {
    pub fn workflow(&self) -> &str {
        match self {
            Self::Subflow { workflow }
            | Self::ForEach { workflow, .. }
            | Self::Loop { workflow, .. } => workflow,
        }
    }
}
struct Container(bool);
#[async_trait]
impl NodeExecutor for Container {
    fn specification(&self) -> NodeSpec {
        let kind = if self.0 { "foreach" } else { "subflow" };
        let mut config = json!({"type":"object","properties":{"workflow":{"type":"string","minLength":1,"maxLength":64}},"required":["workflow"],"additionalProperties":false});
        if self.0 {
            config["properties"]["maxItems"] =
                json!({"type":"integer","minimum":1,"maximum":LIMIT_WORKFLOW_COLLECTION_ITEMS});
            config["required"]
                .as_array_mut()
                .unwrap()
                .push(json!("maxItems"));
        }
        NodeSpec {
            kind: kind.into(),
            implementationDigest: digest(format!("armillary-{kind}").as_bytes()),
            configSchema: config,
            inputSchema: if self.0 {
                json!({"type":"array","maxItems":LIMIT_WORKFLOW_COLLECTION_ITEMS})
            } else {
                json!({})
            },
            outputSchema: if self.0 {
                json!({"type":"array","maxItems":LIMIT_WORKFLOW_COLLECTION_ITEMS})
            } else {
                json!({})
            },
            sideEffect: SideEffect::None,
        }
    }
    fn composition(&self, config: &Value) -> Result<Option<Composition>> {
        let workflow = config["workflow"]
            .as_str()
            .ok_or_else(|| Fault::new("workflow.config", "Workflow alias is required"))?
            .into();
        Ok(Some(if self.0 {
            Composition::ForEach {
                workflow,
                maxItems: config["maxItems"]
                    .as_u64()
                    .filter(|number| (1..=LIMIT_WORKFLOW_COLLECTION_ITEMS).contains(number))
                    .ok_or_else(|| Fault::new("workflow.config", "maxItems must be 1..16"))?,
            }
        } else {
            Composition::Subflow { workflow }
        }))
    }
    async fn execute(
        &self,
        _context: &NodeContext,
        _config: &Value,
        _input: &Value,
    ) -> Result<Value> {
        Err(Fault::new(
            "workflow.container",
            "Composition must be dispatched by the workflow scheduler",
        ))
    }
}
pub(super) fn builtins() -> Vec<Arc<dyn NodeExecutor>> {
    vec![
        Arc::new(Container(false)),
        Arc::new(Container(true)),
        Arc::new(super::loopNode::LoopNode),
    ]
}

#[derive(Clone)]
pub struct CompositionPlan {
    pub bindings: BTreeMap<String, WorkflowDefinition>,
    pub paths: BTreeMap<String, WorkflowNode>,
}
impl CompositionPlan {
    pub(super) fn new(
        registry: &Registry,
        root: &WorkflowDefinition,
        snapshot: &SessionSnapshot,
    ) -> Result<Self> {
        let mut plan = Self {
            bindings: BTreeMap::new(),
            paths: BTreeMap::new(),
        };
        plan.visit(registry, root, snapshot, "", &mut Vec::new())?;
        Ok(plan)
    }
    fn visit(
        &mut self,
        registry: &Registry,
        definition: &WorkflowDefinition,
        snapshot: &SessionSnapshot,
        prefix: &str,
        stack: &mut Vec<(String, u64)>,
    ) -> Result<()> {
        let identity = (definition.id.clone(), definition.revision);
        if stack.contains(&identity) {
            return Err(Fault::new(
                "workflow.recursion",
                "Workflow composition is recursive",
            ));
        }
        if stack.len() > LIMIT_WORKFLOW_NESTING as usize {
            return Err(Fault::new(
                "workflow.nesting",
                "Workflow exceeds four nested child levels",
            ));
        }
        registry.validate(definition, Some(snapshot))?;
        stack.push(identity);
        for node in &definition.nodes {
            let path = join(prefix, &node.id)?;
            if self.paths.insert(path.clone(), node.clone()).is_some() {
                return Err(Fault::new("workflow.path", "Duplicate expanded step path"));
            }
            if self.paths.len() > LIMIT_WORKFLOW_EXPANDED_NODES as usize {
                return Err(Fault::new(
                    "workflow.expansionLimit",
                    "Composition exceeds 32 expanded nodes including containers",
                ));
            }
            if let Some(composition) = registry
                .entry(&node.kind)?
                .executor
                .composition(&node.config)?
            {
                let alias = composition.workflow();
                let child = snapshot
                    .workflowDefinitions
                    .as_ref()
                    .and_then(|definitions| definitions.get(alias))
                    .ok_or_else(|| {
                        Fault::new(
                            "workflow.notBound",
                            "Child workflow alias is not bound in this Session",
                        )
                        .param("workflow", alias)
                    })?;
                self.bindings.insert(alias.into(), child.clone());
                match &composition {
                    Composition::Subflow { .. } => {
                        self.visit(registry, child, snapshot, &path, stack)?
                    }
                    Composition::ForEach { maxItems, .. } => {
                        if !(1..=LIMIT_WORKFLOW_COLLECTION_ITEMS).contains(maxItems) {
                            return Err(Fault::new(
                                "workflow.expansionLimit",
                                "Collection limit must be 1..16",
                            ));
                        }
                        for index in 0..*maxItems {
                            self.visit(
                                registry,
                                child,
                                snapshot,
                                &join(&path, &index.to_string())?,
                                stack,
                            )?;
                        }
                    }
                    Composition::Loop { maxIterations, .. } => {
                        for iteration in 0..*maxIterations {
                            self.visit(
                                registry,
                                child,
                                snapshot,
                                &join(&join(&path, "iterations")?, &iteration.to_string())?,
                                stack,
                            )?;
                        }
                    }
                }
            }
        }
        stack.pop();
        Ok(())
    }
    /// The composition section of every prepared plan: bound child definitions,
    /// their node identities and the attempt limit of each expanded step path.
    pub fn prepared(&self, registry: &Registry) -> Result<Value> {
        let identities = self
            .bindings
            .iter()
            .map(|(alias, definition)| Ok((alias.clone(), registry.identities(definition)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let stepLimits = self
            .paths
            .iter()
            .map(|(path, node)| (path, node.maxAttempts))
            .collect::<BTreeMap<_, _>>();
        Ok(
            json!({"version":1,"definitions":self.bindings,"nodes":identities,"stepLimits":stepLimits}),
        )
    }
    pub fn validateCheckpoints(
        &self,
        registry: &Registry,
        steps: &[WorkflowStepRun],
    ) -> Result<()> {
        let mut seen = BTreeSet::new();
        for step in steps {
            let path = stepPath(step);
            let node = self.paths.get(path).ok_or_else(|| {
                Fault::new("workflow.checkpoint", "Unknown checkpoint path").param("path", path)
            })?;
            if node.id != step.nodeId
                || !seen.insert(path)
                || step.attempt == 0
                || step.attempt > node.maxAttempts
            {
                return Err(Fault::new(
                    "workflow.checkpoint",
                    "Checkpoint identity or attempt is invalid",
                ));
            }
            if step.state == WorkflowStepState::Running {
                return Err(Fault::new(
                    "workflow.busy",
                    "A workflow step is already running",
                ));
            }
            if !matches!(
                step.state,
                WorkflowStepState::Completed
                    | WorkflowStepState::Skipped
                    | WorkflowStepState::Waiting
            ) && step.attempt >= node.maxAttempts
            {
                return Err(
                    Fault::new("workflow.attempts", "Step attempt budget exhausted")
                        .param("node", path),
                );
            }
            if step.state == WorkflowStepState::Completed {
                let value = step.output.as_ref().ok_or_else(|| {
                    Fault::new("workflow.checkpoint", "Completed step lacks output")
                })?;
                bounded(value)?;
                registry
                    .schema(&registry.resolve(node)?.outputSchema)?
                    .validate(value)
                    .map_err(|error| diagnostic("workflow.checkpoint", error))?;
            }
            if matches!(
                step.state,
                WorkflowStepState::Completed | WorkflowStepState::Skipped
            ) {
                let prefix = format!("{path}/");
                if steps.iter().any(|existing| {
                    stepPath(existing).starts_with(&prefix)
                        && (step.state == WorkflowStepState::Skipped
                            || !matches!(
                                existing.state,
                                WorkflowStepState::Completed | WorkflowStepState::Skipped
                            ))
                }) {
                    return Err(Fault::new(
                        "workflow.checkpoint",
                        "Completed container has unresolved descendants",
                    ));
                }
            }
        }
        Ok(())
    }
}
pub(super) fn join(prefix: &str, node: &str) -> Result<String> {
    let path = if prefix.is_empty() {
        node.into()
    } else {
        format!("{prefix}/{node}")
    };
    if path.len() > crate::limits::WORKFLOW_STEP_PATH_BYTES {
        return Err(Fault::new(
            "workflow.pathLimit",
            format!(
                "Step path exceeds {}",
                crate::limits::byteSize(crate::limits::WORKFLOW_STEP_PATH_BYTES)
            ),
        ));
    }
    Ok(path)
}
