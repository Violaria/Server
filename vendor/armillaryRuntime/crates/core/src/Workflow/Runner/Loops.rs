use super::*;

impl Runner {
    pub(super) async fn feedback(
        self: Arc<Self>,
        context: &NodeContext,
        body: WorkflowDefinition,
        mut state: Value,
        stateSchema: Value,
        maxIterations: u64,
    ) -> Result<Value> {
        let validator = self.registry.schema(&stateSchema)?;
        for iteration in 0..maxIterations {
            if context.session.control.cancel.is_cancelled() {
                return Err(Fault::cancelled());
            }
            validator
                .validate(&state)
                .map_err(|error| diagnostic("workflow.loopState", error))?;
            let input = json!({"iteration":iteration,"state":state});
            let restored = self.journal.iteration(context, iteration, &input).await?;
            let output = if let Some(output) = restored {
                output
            } else {
                let prefix = join(
                    &join(&context.stepPath, "iterations")?,
                    &iteration.to_string(),
                )?;
                let output = self
                    .clone()
                    .scope(
                        context.session.clone(),
                        body.clone(),
                        input.clone(),
                        prefix,
                        context.deadline,
                    )
                    .await?;
                ArmillaryProtocol::ValidateDocument("WorkflowLoopBodyOutput", &output)
                    .map_err(|error| Fault::new("workflow.loopOutput", error))?;
                validator
                    .validate(&output["state"])
                    .map_err(|error| diagnostic("workflow.loopState", error))?;
                self.journal
                    .commitIteration(context, iteration, &input, &output)
                    .await?;
                output
            };
            ArmillaryProtocol::ValidateDocument("WorkflowLoopBodyOutput", &output)
                .map_err(|error| Fault::new("workflow.checkpoint", error))?;
            state = output["state"].clone();
            validator
                .validate(&state)
                .map_err(|error| diagnostic("workflow.checkpoint", error))?;
            let done = output["done"].as_bool().ok_or_else(|| {
                Fault::new("workflow.loopOutput", "Loop completion must be a boolean")
            })?;
            if done || iteration + 1 == maxIterations {
                return Ok(
                    json!({"status":if done {"completed"} else {"exhausted"},"iterations":iteration+1,"state":state,"result":output["result"]}),
                );
            }
        }
        Err(Fault::new(
            "workflow.config",
            "Loop must permit at least one iteration",
        ))
    }
}
