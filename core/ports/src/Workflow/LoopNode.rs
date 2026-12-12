use super::*;

pub(super) struct LoopNode;
#[async_trait]
impl NodeExecutor for LoopNode {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "Loop".into(),
            ImplementationDigest: Digest(b"armillaryLoop"),
            ConfigSchema: DataNodes::ProtocolSchema("WorkflowLoopConfig"),
            InputSchema: json!({}),
            OutputSchema: DataNodes::ProtocolSchema("WorkflowLoopOutput"),
            SideEffect: SideEffect::None,
        }
    }
    fn Resolve(&self, Config: &Value) -> Result<WorkflowResolvedNode> {
        let mut Contract = DefaultContract(&self.Specification());
        Contract.InputSchema = Config["StateSchema"].clone();
        Schema(&Contract.InputSchema)?;
        Ok(Contract)
    }
    fn Composition(&self, Config: &Value) -> Result<Option<Composition>> {
        let Config: WorkflowLoopConfig = serde_json::from_value(Config.clone())
            .map_err(|Error| Diagnostic("Workflow.Config", Error))?;
        if !(1..=LimitWorkflowIterations).contains(&Config.MaxIterations) {
            return Err(Fault::New(
                "Workflow.ExpansionLimit",
                "Loop iteration limit is invalid",
            ));
        }
        Ok(Some(Composition::Loop {
            Workflow: Config.Workflow,
            MaxIterations: Config.MaxIterations,
            StateSchema: Config.StateSchema,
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
            "Loop must run through workflow composition",
        ))
    }
}
