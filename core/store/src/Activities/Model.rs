use super::*;
#[async_trait]
impl AgentJournal for StepJournal {
    fn AutomaticCompaction(&self) -> Option<&dyn CompactionJournal> {
        None
    }
    async fn Deadline(&self) -> Result<Option<tokio::time::Instant>> {
        Ok(None)
    }
    async fn PendingModel(&self) -> Result<Option<ArmillaryServerPorts::SamplingReservation>> {
        self.Ready().await?;
        let mut Transaction = self
            .Store
            .Write
            .BeginImmediate(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Guard(&mut Transaction).await?;
        let Value = self
            .Scope()
            .PendingModel(&mut Transaction, self.Context.Attempt)
            .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Value)
    }

    async fn State(&self) -> Result<AgentState> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        let (Turns, ChargedTokens) = self.Scope().ModelUsage(&mut Transaction).await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(AgentState {
            Messages: self.Messages().await?,
            Turns,
            ChargedTokens,
        })
    }
    async fn ReserveModel(&self, Tokens: u64) -> Result<String> {
        self.ReserveSelectedModel(Tokens, None).await
    }
    async fn ReserveSelectedModel(&self, Tokens: u64, Selection: Option<&str>) -> Result<String> {
        loop {
            self.Ready().await?;
            let mut Transaction = self
                .Store
                .Write
                .Begin(&self.Store.Pool)
                .await
                .map_err(Database)?;
            if let Err(Error) = self.Guard(&mut Transaction).await {
                if Error.Code == "Workflow.Paused" {
                    continue;
                }
                return Err(Error);
            }
            let Snapshot = crate::ModelSelectors::Selected(
                &mut Transaction,
                &self.Context.Session.Snapshot,
                &self.GatewayAuthority().Owner,
                Selection,
            )
            .await?;
            let Id = self
                .Scope()
                .ReserveModel(
                    &mut Transaction,
                    &self.ModelRequest,
                    Tokens,
                    &self.Context.Session.Snapshot.Recipe.Budget,
                    self.Context.Attempt,
                )
                .await?;
            let ParentDeadline =
                crate::WorkflowBudgets::Parent(&mut Transaction, &self.Context.WorkflowId)
                    .await?
                    .Deadline()?;
            let ExecutionDeadline = self.Context.Deadline.min(ParentDeadline);
            let Remaining = ExecutionDeadline
                .checked_duration_since(tokio::time::Instant::now())
                .filter(|Duration| !Duration.is_zero())
                .ok_or_else(|| {
                    Fault::New(
                        "Budget.Timeout",
                        "Original workflow sampling deadline expired",
                    )
                })?;
            let Deadline = crate::MemoryFederation::NowMs()
                .checked_add(u64::try_from(Remaining.as_millis()).map_err(Database)?)
                .filter(|Deadline| *Deadline <= ArmillaryServerPorts::Limits::ExactInteger)
                .ok_or_else(|| Database("Invalid workflow sampling deadline"))?;
            sqlx::query("UPDATE WorkflowActivities SET ModelDeadlineMs=? WHERE JobId=? AND StepPath=? AND Id=? AND Kind='Model' AND ModelDeadlineMs IS NULL")
                .bind(Deadline as i64).bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(&Id)
                .execute(&mut **Transaction).await.map_err(Database)?;
            crate::ModelSelectors::Sampling::Reserve(
                &mut Transaction,
                &Snapshot,
                &self.GatewayAuthority().Owner,
                &ArmillaryServerPorts::SamplingReservation {
                    Id: Id.clone(),
                    Tokens,
                },
                crate::ModelSelectors::Sampling::OwnerBudget::Workflow {
                    Job: &self.Context.WorkflowId,
                    Path: &self.Context.StepPath,
                    Limit: self.Context.Session.Snapshot.Recipe.Budget.MaxOutputTokens,
                    Deadline: ExecutionDeadline,
                },
            )
            .await?;
            self.Notice(&mut Transaction, "Model", &Id).await?;
            crate::WorkflowBudgets::Enforce(&mut Transaction, &self.Context.WorkflowId).await?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(Id);
        }
    }
    async fn CommitModel(&self, Reservation: &str, Output: &ModelOutput) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.Scope()
            .CommitModel(&mut Transaction, Reservation, Output)
            .await?;
        let mut Message = Output.Message.clone();
        Message.Id = format!("model:{Reservation}");
        self.RecordMessage(&mut Transaction, &Message).await?;
        self.Notice(&mut Transaction, "Model", Reservation).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
