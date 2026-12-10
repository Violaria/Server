use super::*;
#[async_trait]
impl AgentJournal for StepJournal {
    async fn pendingModel(&self) -> Result<Option<ArmillaryCore::SamplingReservation>> {
        self.ready().await?;
        let mut transaction = self
            .store
            .write
            .beginImmediate(&self.store.pool)
            .await
            .map_err(database)?;
        self.guard(&mut transaction).await?;
        let value = self
            .scope()
            .pendingModel(&mut transaction, self.context.attempt)
            .await?;
        transaction.commit().await.map_err(database)?;
        Ok(value)
    }

    async fn state(&self) -> Result<AgentState> {
        let mut transaction = self.store.pool.begin().await.map_err(database)?;
        let (turns, chargedTokens) = self.scope().modelUsage(&mut transaction).await?;
        transaction.commit().await.map_err(database)?;
        Ok(AgentState {
            messages: self.messages().await?,
            turns,
            chargedTokens,
        })
    }
    async fn reserveModel(&self, tokens: u64) -> Result<String> {
        self.reserveSelectedModel(tokens, None).await
    }
    async fn reserveSelectedModel(&self, tokens: u64, selection: Option<&str>) -> Result<String> {
        loop {
            self.ready().await?;
            let mut transaction = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            if let Err(error) = self.guard(&mut transaction).await {
                if error.code == "workflow.paused" {
                    continue;
                }
                return Err(error);
            }
            let snapshot = crate::ModelSelectors::selected(
                &mut transaction,
                &self.context.session.snapshot,
                &self.gatewayAuthority().owner,
                selection,
            )
            .await?;
            let id = self
                .scope()
                .reserveModel(
                    &mut transaction,
                    &self.modelRequest,
                    tokens,
                    &self.context.session.snapshot.recipe.budget,
                    self.context.attempt,
                )
                .await?;
            let parentDeadline =
                crate::WorkflowBudgets::parent(&mut transaction, &self.context.workflowId)
                    .await?
                    .deadline()?;
            let executionDeadline = self.context.deadline.min(parentDeadline);
            let remaining = executionDeadline
                .checked_duration_since(tokio::time::Instant::now())
                .filter(|duration| !duration.is_zero())
                .ok_or_else(|| {
                    Fault::new(
                        "budget.timeout",
                        "Original workflow sampling deadline expired",
                    )
                })?;
            let deadline = crate::MemoryFederation::nowMs()
                .checked_add(u64::try_from(remaining.as_millis()).map_err(database)?)
                .filter(|deadline| *deadline <= ArmillaryCore::Limits::EXACT_INTEGER)
                .ok_or_else(|| database("Invalid workflow sampling deadline"))?;
            sqlx::query("UPDATE WorkflowActivities SET ModelDeadlineMs=? WHERE JobId=? AND StepPath=? AND Id=? AND Kind='model' AND ModelDeadlineMs IS NULL")
                .bind(deadline as i64).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&id)
                .execute(&mut **transaction).await.map_err(database)?;
            crate::ModelSelectors::Sampling::reserve(
                &mut transaction,
                &snapshot,
                &self.gatewayAuthority().owner,
                &ArmillaryCore::SamplingReservation {
                    id: id.clone(),
                    tokens,
                },
                crate::ModelSelectors::Sampling::OwnerBudget::Workflow {
                    job: &self.context.workflowId,
                    path: &self.context.stepPath,
                    limit: self.context.session.snapshot.recipe.budget.maxOutputTokens,
                    deadline: executionDeadline,
                },
            )
            .await?;
            self.notice(&mut transaction, "model", &id).await?;
            crate::WorkflowBudgets::enforce(&mut transaction, &self.context.workflowId).await?;
            transaction.commit().await.map_err(database)?;
            return Ok(id);
        }
    }
    async fn commitModel(&self, reservation: &str, output: &ModelOutput) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        self.scope()
            .commitModel(&mut transaction, reservation, output)
            .await?;
        let mut message = output.message.clone();
        message.id = format!("model:{reservation}");
        self.recordMessage(&mut transaction, &message).await?;
        self.notice(&mut transaction, "model", reservation).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
