use super::*;

/// Builds the versioned definition accepted by the same registry as JSON.
pub struct WorkflowBuilder {
    Definition: WorkflowDefinition,
}

impl WorkflowBuilder {
    pub fn New(
        Reference: VersionRef,
        InputSchema: Value,
        OutputSchema: Value,
        MaxConcurrent: u64,
        TimeoutSeconds: u64,
    ) -> Self {
        Self {
            Definition: WorkflowDefinition {
                Id: Reference.Id,
                Revision: Reference.Revision,
                InputSchema,
                OutputSchema,
                Nodes: Vec::new(),
                Output: Value::Null,
                MaxConcurrent,
                TimeoutSeconds,
                Budget: None,
            },
        }
    }

    /// Adds a node and makes data dependencies explicit in the resulting definition.
    pub fn Node(&mut self, mut Node: WorkflowNode) -> Result<&mut Self> {
        Node.DependsOn = NodeDependencies(&Node, self.Definition.Nodes.len())?
            .into_iter()
            .collect();
        self.Definition.Nodes.push(Node);
        Ok(self)
    }

    pub fn Budget(&mut self, Budget: WorkflowBudget) -> &mut Self {
        self.Definition.Budget = Some(Budget);
        self
    }

    pub fn Input(Pointer: &str) -> Result<Value> {
        let Value = json!({"$Input":Pointer});
        Mapping::Reference(&Value)?;
        Ok(Value)
    }

    pub fn Step(Node: &str, Pointer: &str) -> Result<Value> {
        let Value = json!({"$Step":Node,"Pointer":Pointer});
        Mapping::Reference(&Value)?;
        Ok(Value)
    }

    pub fn Finish(mut self, Output: Value, Registry: &Registry) -> Result<WorkflowDefinition> {
        self.Definition.Output = Output;
        Registry.Validate(&self.Definition, None)?;
        Ok(self.Definition)
    }
}
