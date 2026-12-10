use super::*;

pub(super) struct LoopNode;
#[async_trait]
impl NodeExecutor for LoopNode {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "loop".into(),
            implementationDigest: digest(b"armillaryLoop"),
            configSchema: dataNodes::protocolSchema("WorkflowLoopConfig"),
            inputSchema: json!({}),
            outputSchema: dataNodes::protocolSchema("WorkflowLoopOutput"),
            sideEffect: SideEffect::None,
        }
    }
    fn resolve(&self, config: &Value) -> Result<WorkflowResolvedNode> {
        let mut contract = defaultContract(&self.specification());
        contract.inputSchema = config["stateSchema"].clone();
        schema(&contract.inputSchema)?;
        Ok(contract)
    }
    fn composition(&self, config: &Value) -> Result<Option<Composition>> {
        let config: WorkflowLoopConfig = serde_json::from_value(config.clone())
            .map_err(|error| diagnostic("workflow.config", error))?;
        if !(1..=LIMIT_WORKFLOW_ITERATIONS).contains(&config.maxIterations) {
            return Err(Fault::new(
                "workflow.expansionLimit",
                "Loop iteration limit is invalid",
            ));
        }
        Ok(Some(Composition::Loop {
            workflow: config.workflow,
            maxIterations: config.maxIterations,
            stateSchema: config.stateSchema,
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
            "Loop must run through workflow composition",
        ))
    }
}
