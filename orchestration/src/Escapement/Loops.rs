use super::*;

impl Runner {
    pub(super) async fn Feedback(
        self: Arc<Self>,
        Context: &NodeContext,
        Body: WorkflowDefinition,
        mut State: Value,
        StateSchema: Value,
        MaxIterations: u64,
    ) -> Result<Value> {
        let Validator = self.Registry.Schema(&StateSchema)?;
        for Iteration in 0..MaxIterations {
            if Context.Session.Control.Cancel.is_cancelled() {
                return Err(Fault::Cancelled());
            }
            Validator
                .validate(&State)
                .map_err(|Error| Diagnostic("Workflow.LoopState", Error))?;
            let Input = json!({"Iteration":Iteration,"State":State});
            let Restored = self.Journal.Iteration(Context, Iteration, &Input).await?;
            let Output = if let Some(Output) = Restored {
                Output
            } else {
                let Prefix = Join(
                    &Join(&Context.StepPath, "Iterations")?,
                    &Iteration.to_string(),
                )?;
                let Output = self
                    .clone()
                    .Scope(
                        Context.Session.clone(),
                        Body.clone(),
                        Input.clone(),
                        Prefix,
                        Context.Deadline,
                    )
                    .await?;
                ArmillaryProtocol::ValidateDocument("WorkflowLoopBodyOutput", &Output)
                    .map_err(|Error| Fault::New("Workflow.LoopOutput", Error))?;
                Validator
                    .validate(&Output["State"])
                    .map_err(|Error| Diagnostic("Workflow.LoopState", Error))?;
                self.Journal
                    .CommitIteration(Context, Iteration, &Input, &Output)
                    .await?;
                Output
            };
            ArmillaryProtocol::ValidateDocument("WorkflowLoopBodyOutput", &Output)
                .map_err(|Error| Fault::New("Workflow.Checkpoint", Error))?;
            State = Output["State"].clone();
            Validator
                .validate(&State)
                .map_err(|Error| Diagnostic("Workflow.Checkpoint", Error))?;
            let Done = Output["Done"].as_bool().ok_or_else(|| {
                Fault::New("Workflow.LoopOutput", "Loop completion must be a boolean")
            })?;
            if Done || Iteration + 1 == MaxIterations {
                return Ok(
                    json!({"Status":if Done {"Completed"} else {"Exhausted"},"Iterations":Iteration+1,"State":State,"Result":Output["Result"]}),
                );
            }
        }
        Err(Fault::New(
            "Workflow.Config",
            "Loop must permit at least one iteration",
        ))
    }
}
