use super::*;

/// Builds the versioned definition accepted by the same registry as JSON.
pub struct WorkflowBuilder {
    definition: WorkflowDefinition,
}

impl WorkflowBuilder {
    pub fn new(
        reference: VersionRef,
        inputSchema: Value,
        outputSchema: Value,
        maxConcurrent: u64,
        timeoutSeconds: u64,
    ) -> Self {
        Self {
            definition: WorkflowDefinition {
                id: reference.id,
                revision: reference.revision,
                inputSchema,
                outputSchema,
                nodes: Vec::new(),
                output: Value::Null,
                maxConcurrent,
                timeoutSeconds,
                budget: None,
            },
        }
    }

    /// Adds a node and makes data dependencies explicit in the resulting definition.
    pub fn node(&mut self, mut node: WorkflowNode) -> Result<&mut Self> {
        node.dependsOn = nodeDependencies(&node, self.definition.nodes.len())?
            .into_iter()
            .collect();
        self.definition.nodes.push(node);
        Ok(self)
    }

    pub fn budget(&mut self, budget: WorkflowBudget) -> &mut Self {
        self.definition.budget = Some(budget);
        self
    }

    pub fn input(pointer: &str) -> Result<Value> {
        let value = json!({"$input":pointer});
        mapping::reference(&value)?;
        Ok(value)
    }

    pub fn step(node: &str, pointer: &str) -> Result<Value> {
        let value = json!({"$step":node,"pointer":pointer});
        mapping::reference(&value)?;
        Ok(value)
    }

    pub fn finish(mut self, output: Value, registry: &Registry) -> Result<WorkflowDefinition> {
        self.definition.output = output;
        registry.validate(&self.definition, None)?;
        Ok(self.definition)
    }
}
