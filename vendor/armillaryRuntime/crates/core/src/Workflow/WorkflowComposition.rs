use super::*;

/// A composition describes structure; the scheduler retains ownership of execution.
#[derive(Clone, Debug)]
pub enum Composition {
    Subflow {
        Workflow: String,
    },
    ForEach {
        Workflow: String,
        MaxItems: u64,
    },
    Loop {
        Workflow: String,
        MaxIterations: u64,
        StateSchema: Value,
    },
}
impl Composition {
    pub fn Workflow(&self) -> &str {
        match self {
            Self::Subflow { Workflow }
            | Self::ForEach { Workflow, .. }
            | Self::Loop { Workflow, .. } => Workflow,
        }
    }
}
struct Container(bool);
#[async_trait]
impl NodeExecutor for Container {
    fn Specification(&self) -> NodeSpec {
        let Kind = if self.0 { "Foreach" } else { "Subflow" };
        let mut Config = json!({"type":"object","properties":{"Workflow":{"type":"string","minLength":1,"maxLength":64}},"required":["Workflow"],"additionalProperties":false});
        if self.0 {
            Config["properties"]["maxItems"] =
                json!({"type":"integer","minimum":1,"maximum":LimitWorkflowCollectionItems});
            Config["required"]
                .as_array_mut()
                .unwrap()
                .push(json!("maxItems"));
        }
        NodeSpec {
            Kind: Kind.into(),
            ImplementationDigest: Digest(format!("armillary-{Kind}").as_bytes()),
            ConfigSchema: Config,
            InputSchema: if self.0 {
                json!({"type":"array","maxItems":LimitWorkflowCollectionItems})
            } else {
                json!({})
            },
            OutputSchema: if self.0 {
                json!({"type":"array","maxItems":LimitWorkflowCollectionItems})
            } else {
                json!({})
            },
            SideEffect: SideEffect::None,
        }
    }
    fn Composition(&self, Config: &Value) -> Result<Option<Composition>> {
        let Workflow = Config["Workflow"]
            .as_str()
            .ok_or_else(|| Fault::New("Workflow.Config", "Workflow alias is required"))?
            .into();
        Ok(Some(if self.0 {
            Composition::ForEach {
                Workflow,
                MaxItems: Config["MaxItems"]
                    .as_u64()
                    .filter(|Number| (1..=LimitWorkflowCollectionItems).contains(Number))
                    .ok_or_else(|| Fault::New("Workflow.Config", "maxItems must be 1..16"))?,
            }
        } else {
            Composition::Subflow { Workflow }
        }))
    }
    async fn Execute(
        &self,
        _Context: &NodeContext,
        _Config: &Value,
        _Input: &Value,
    ) -> Result<Value> {
        Err(Fault::New(
            "Workflow.Container",
            "Composition must be dispatched by the workflow scheduler",
        ))
    }
}
pub(super) fn Builtins() -> Vec<Arc<dyn NodeExecutor>> {
    vec![
        Arc::new(Container(false)),
        Arc::new(Container(true)),
        Arc::new(super::LoopNode::LoopNode),
    ]
}

#[derive(Clone)]
pub struct CompositionPlan {
    pub Bindings: BTreeMap<String, WorkflowDefinition>,
    pub Paths: BTreeMap<String, WorkflowNode>,
}
impl CompositionPlan {
    pub(super) fn New(
        Registry: &Registry,
        Root: &WorkflowDefinition,
        Snapshot: &SessionSnapshot,
    ) -> Result<Self> {
        let mut Plan = Self {
            Bindings: BTreeMap::new(),
            Paths: BTreeMap::new(),
        };
        Plan.Visit(Registry, Root, Snapshot, "", &mut Vec::new())?;
        Ok(Plan)
    }
    fn Visit(
        &mut self,
        Registry: &Registry,
        Definition: &WorkflowDefinition,
        Snapshot: &SessionSnapshot,
        Prefix: &str,
        Stack: &mut Vec<(String, u64)>,
    ) -> Result<()> {
        let Identity = (Definition.Id.clone(), Definition.Revision);
        if Stack.contains(&Identity) {
            return Err(Fault::New(
                "Workflow.Recursion",
                "Workflow composition is recursive",
            ));
        }
        if Stack.len() > LimitWorkflowNesting as usize {
            return Err(Fault::New(
                "Workflow.Nesting",
                "Workflow exceeds four nested child levels",
            ));
        }
        Registry.Validate(Definition, Some(Snapshot))?;
        Stack.push(Identity);
        for Node in &Definition.Nodes {
            let Path = Join(Prefix, &Node.Id)?;
            if self.Paths.insert(Path.clone(), Node.clone()).is_some() {
                return Err(Fault::New("Workflow.Path", "Duplicate expanded step path"));
            }
            if self.Paths.len() > LimitWorkflowExpandedNodes as usize {
                return Err(Fault::New(
                    "Workflow.ExpansionLimit",
                    "Composition exceeds 32 expanded nodes including containers",
                ));
            }
            if let Some(Composition) = Registry
                .Entry(&Node.Kind)?
                .Executor
                .Composition(&Node.Config)?
            {
                let Alias = Composition.Workflow();
                let Child = Snapshot
                    .WorkflowDefinitions
                    .as_ref()
                    .and_then(|Definitions| Definitions.get(Alias))
                    .ok_or_else(|| {
                        Fault::New(
                            "Workflow.NotBound",
                            "Child workflow alias is not bound in this Session",
                        )
                        .Param("Workflow", Alias)
                    })?;
                self.Bindings.insert(Alias.into(), Child.clone());
                match &Composition {
                    Composition::Subflow { .. } => {
                        self.Visit(Registry, Child, Snapshot, &Path, Stack)?
                    }
                    Composition::ForEach { MaxItems, .. } => {
                        if !(1..=LimitWorkflowCollectionItems).contains(MaxItems) {
                            return Err(Fault::New(
                                "Workflow.ExpansionLimit",
                                "Collection limit must be 1..16",
                            ));
                        }
                        for Index in 0..*MaxItems {
                            self.Visit(
                                Registry,
                                Child,
                                Snapshot,
                                &Join(&Path, &Index.to_string())?,
                                Stack,
                            )?;
                        }
                    }
                    Composition::Loop { MaxIterations, .. } => {
                        for Iteration in 0..*MaxIterations {
                            self.Visit(
                                Registry,
                                Child,
                                Snapshot,
                                &Join(&Join(&Path, "Iterations")?, &Iteration.to_string())?,
                                Stack,
                            )?;
                        }
                    }
                }
            }
        }
        Stack.pop();
        Ok(())
    }
    /// The composition section of every prepared plan: bound child definitions,
    /// their node identities and the attempt limit of each expanded step path.
    pub fn Prepared(&self, Registry: &Registry) -> Result<Value> {
        let Identities = self
            .Bindings
            .iter()
            .map(|(Alias, Definition)| Ok((Alias.clone(), Registry.Identities(Definition)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let StepLimits = self
            .Paths
            .iter()
            .map(|(Path, Node)| (Path, Node.MaxAttempts))
            .collect::<BTreeMap<_, _>>();
        Ok(
            json!({"Version":1,"Definitions":self.Bindings,"Nodes":Identities,"StepLimits":StepLimits}),
        )
    }
    pub fn ValidateCheckpoints(
        &self,
        Registry: &Registry,
        Steps: &[WorkflowStepRun],
    ) -> Result<()> {
        let mut Seen = BTreeSet::new();
        for Step in Steps {
            let Path = StepPath(Step);
            let Node = self.Paths.get(Path).ok_or_else(|| {
                Fault::New("Workflow.Checkpoint", "Unknown checkpoint path").Param("Path", Path)
            })?;
            if Node.Id != Step.NodeId
                || !Seen.insert(Path)
                || Step.Attempt == 0
                || Step.Attempt > Node.MaxAttempts
            {
                return Err(Fault::New(
                    "Workflow.Checkpoint",
                    "Checkpoint identity or attempt is invalid",
                ));
            }
            if Step.State == WorkflowStepState::Running {
                return Err(Fault::New(
                    "Workflow.Busy",
                    "A workflow step is already running",
                ));
            }
            if !matches!(
                Step.State,
                WorkflowStepState::Completed
                    | WorkflowStepState::Skipped
                    | WorkflowStepState::Waiting
            ) && Step.Attempt >= Node.MaxAttempts
            {
                return Err(
                    Fault::New("Workflow.Attempts", "Step attempt budget exhausted")
                        .Param("Node", Path),
                );
            }
            if Step.State == WorkflowStepState::Completed {
                let Value = Step.Output.as_ref().ok_or_else(|| {
                    Fault::New("Workflow.Checkpoint", "Completed step lacks output")
                })?;
                Bounded(Value)?;
                Registry
                    .Schema(&Registry.Resolve(Node)?.OutputSchema)?
                    .validate(Value)
                    .map_err(|Error| Diagnostic("Workflow.Checkpoint", Error))?;
            }
            if matches!(
                Step.State,
                WorkflowStepState::Completed | WorkflowStepState::Skipped
            ) {
                let Prefix = format!("{Path}/");
                if Steps.iter().any(|Existing| {
                    StepPath(Existing).starts_with(&Prefix)
                        && (Step.State == WorkflowStepState::Skipped
                            || !matches!(
                                Existing.State,
                                WorkflowStepState::Completed | WorkflowStepState::Skipped
                            ))
                }) {
                    return Err(Fault::New(
                        "Workflow.Checkpoint",
                        "Completed container has unresolved descendants",
                    ));
                }
            }
        }
        Ok(())
    }
}
pub(super) fn Join(Prefix: &str, Node: &str) -> Result<String> {
    let Path = if Prefix.is_empty() {
        Node.into()
    } else {
        format!("{Prefix}/{Node}")
    };
    if Path.len() > crate::Limits::WorkflowStepPathBytes {
        return Err(Fault::New(
            "Workflow.PathLimit",
            format!(
                "Step path exceeds {}",
                crate::Limits::ByteSize(crate::Limits::WorkflowStepPathBytes)
            ),
        ));
    }
    Ok(Path)
}
