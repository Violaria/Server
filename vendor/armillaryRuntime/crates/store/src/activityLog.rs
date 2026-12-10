//! Shared durable model/tool receipts. Ownership and lifecycle stay with each journal.
//! SQL identifiers below are selected only from this closed enum, never caller input.
use super::*;
use armillaryCore::ModelOutput;

pub(crate) enum ActivityScope<'a> {
    Workflow { job: &'a str, path: &'a str },
    Agent { agent: &'a str, execution: &'a str },
}
impl ActivityScope<'_> {
    pub fn keys(&self) -> (&str, &str) {
        match self {
            Self::Workflow { job, path } => (job, path),
            Self::Agent { agent, execution } => (agent, execution),
        }
    }
    pub fn sql(&self, template: &str) -> String {
        let (table, owner, scope) = match self {
            Self::Workflow { .. } => ("workflowActivities", "jobId", "stepPath"),
            Self::Agent { .. } => ("agentActivities", "agentId", "executionId"),
        };
        template
            .replace("{table}", table)
            .replace("{owner}", owner)
            .replace("{scope}", scope)
    }
    fn reconcileCode(&self) -> &'static str {
        match self {
            Self::Workflow { .. } => "workflow.reconcileRequired",
            Self::Agent { .. } => "agent.reconcileRequired",
        }
    }
    pub async fn row(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        kind: &str,
        id: &str,
    ) -> Result<Option<SqliteRow>> {
        let (owner, scope) = self.keys();
        sqlx::query(
            &self.sql("SELECT * FROM {table} WHERE {owner}=? AND {scope}=? AND kind=? AND id=?"),
        )
        .bind(owner)
        .bind(scope)
        .bind(kind)
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)
    }
    pub fn knownResult(&self, row: &SqliteRow, call: &ToolCall) -> Result<Option<ToolResult>> {
        if row.get::<String, _>("request") != encode(call)? {
            return Err(Fault::new(
                "tool.callConflict",
                "Agent tool call identity changed",
            ));
        }
        if let Some(saved) = row.get::<Option<String>, _>("result") {
            return decode(&saved).map(Some);
        }
        if row.get::<String, _>("sideEffect") != "none" && row.get::<i64, _>("dispatched") != 0 {
            return Err(Fault::new(
                self.reconcileCode(),
                "Dispatched effect needs an investigated result before replay",
            ));
        }
        Ok(None)
    }
    /// `capture` is what the call's tool declares about verbatim memory
    /// capture; it is kept with the record the call first creates.
    pub async fn ensureCall(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        call: &ToolCall,
        attempt: u64,
        capture: bool,
    ) -> Result<Option<ToolResult>> {
        armillaryCore::workflow::bounded(&json!(call))?;
        let (owner, scope) = self.keys();
        if let Some(row) = self.row(transaction, "tool", &call.id).await? {
            let saved = self.knownResult(&row, call)?;
            if saved.is_none()
                && row.get::<String, _>("state") == "interrupted"
                && row.get::<String, _>("sideEffect") == "none"
            {
                sqlx::query(&self.sql("UPDATE {table} SET dispatched=0 WHERE sequence=?"))
                    .bind(row.get::<i64, _>("sequence"))
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?;
            }
            return Ok(saved);
        }
        let count: i64 = sqlx::query_scalar(
            &self.sql("SELECT count(*) FROM {table} WHERE {owner}=? AND {scope}=? AND kind='tool'"),
        )
        .bind(owner)
        .bind(scope)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if count >= 32 {
            return Err(Fault::new(
                "tool.limit",
                "Agent execution exceeds 32 tool calls",
            ));
        }
        sqlx::query(&self.sql("INSERT INTO {table}({owner},{scope},id,kind,state,attempt,request,capture) VALUES(?,?,?,'tool','running',?,?,?)"))
            .bind(owner).bind(scope).bind(&call.id).bind(attempt as i64).bind(encode(call)?).bind(capture).execute(&mut **transaction).await.map_err(database)?;
        Ok(None)
    }
    /// Validate identity and the prepared effect before writing a result, including reconciliation.
    pub fn validateReceipt(row: &SqliteRow, result: &ToolResult) -> Result<()> {
        armillaryCore::workflow::bounded(&json!(result))?;
        let call: ToolCall = decode(row.get("request"))?;
        validateResult(&call, result)?;
        if let Some(receipt) = &result.receipt {
            let preview: Option<ToolPreview> = row
                .get::<Option<String>, _>("preview")
                .map(|encoded| decode(&encoded))
                .transpose()?;
            if preview.as_ref() != Some(receipt.preview()) {
                return Err(Fault::new(
                    "tool.receiptMismatch",
                    "Receipt does not match the approved preview",
                ));
            }
        }
        Ok(())
    }
    /// Returns false for an identical durable receipt. A conflicting receipt never overwrites it.
    pub async fn saveResult(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        result: &ToolResult,
    ) -> Result<bool> {
        let row = self
            .row(transaction, "tool", &result.callId)
            .await?
            .ok_or_else(|| {
                Fault::new(
                    "tool.missingIntent",
                    "Tool result requires a durable intent",
                )
            })?;
        Self::validateReceipt(&row, result)?;
        if let Some(saved) = row.get::<Option<String>, _>("result") {
            if saved == encode(result)? {
                return Ok(false);
            }
            return Err(Fault::new(
                "tool.resultConflict",
                "A different tool result is already saved",
            ));
        }
        sqlx::query(&self.sql("UPDATE {table} SET state='completed',result=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE sequence=?"))
            .bind(encode(result)?).bind(row.get::<i64, _>("sequence")).execute(&mut **transaction).await.map_err(database)?;
        if row.get::<bool, _>("capture") {
            crate::privateMemory::committedTool(
                transaction,
                self,
                &decode(row.get("request"))?,
                result,
            )
            .await?;
        }
        Ok(true)
    }
    pub async fn modelUsage(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
    ) -> Result<(u64, u64)> {
        let (owner, scope) = self.keys();
        let row = sqlx::query(&self.sql("SELECT count(*) AS turns,coalesce(sum(coalesce(outputTokens,reservedTokens)),0) AS tokens FROM {table} WHERE {owner}=? AND {scope}=? AND kind='model'"))
            .bind(owner).bind(scope).fetch_one(&mut **transaction).await.map_err(database)?;
        let selector: i64 = match self {
            Self::Agent { execution, .. } => sqlx::query_scalar("SELECT coalesce(sum(coalesce(outputTokens,reservedTokens)),0) FROM modelSelectorSamples WHERE accountId=? AND released=0")
                .bind(format!("agent:{execution}")).fetch_one(&mut **transaction).await.map_err(database)?,
            Self::Workflow { job, path } => sqlx::query_scalar("SELECT coalesce(sum(coalesce(outputTokens,reservedTokens)),0) FROM modelSelectorSamples WHERE workflowJob=? AND workflowStep=? AND released=0")
                .bind(job).bind(path).fetch_one(&mut **transaction).await.map_err(database)?,
        };
        Ok((
            row.get::<i64, _>("turns") as u64,
            row.get::<i64, _>("tokens") as u64 + selector as u64,
        ))
    }
    pub async fn pendingModel(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        epoch: u64,
    ) -> Result<Option<armillaryCore::SamplingReservation>> {
        let (owner, scope) = self.keys();
        let row=sqlx::query(&self.sql("SELECT id,reservedTokens FROM {table} WHERE {owner}=? AND {scope}=? AND kind='model' AND result IS NULL ORDER BY sequence DESC LIMIT 1"))
            .bind(owner).bind(scope).fetch_optional(&mut **transaction).await.map_err(database)?;
        let Some(row) = row else { return Ok(None) };
        let id: String = row.get("id");
        let attempt:Option<(String,bool)>=match self {
            Self::Agent {execution,..}=>sqlx::query_as("SELECT a.body,EXISTS(SELECT 1 FROM gatewayResponses r WHERE r.attemptId=a.id) FROM gatewayAttempts a WHERE budgetAccount=? AND budgetSample=?")
                .bind(format!("agent:{execution}")).bind(&id).fetch_optional(&mut **transaction).await.map_err(database)?,
            Self::Workflow {job,path}=>sqlx::query_as("SELECT a.body,EXISTS(SELECT 1 FROM gatewayResponses r WHERE r.attemptId=a.id) FROM gatewayAttempts a WHERE workflowJob=? AND workflowStep=? AND workflowSample=?")
                .bind(job).bind(path).bind(&id).fetch_optional(&mut **transaction).await.map_err(database)?,
        };
        let Some((body, accepted)) = attempt else {
            return Ok(None);
        };
        let attempt: GatewayAttempt = decode(&body)?;
        let knownRemote: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM gatewayRemoteOperations o JOIN gatewayOperationContexts c ON c.attemptId=o.attemptId JOIN gatewayOperationRequests q ON q.attemptId=o.attemptId WHERE o.attemptId=? AND json_extract(o.body,'$.cancelReason') IS NULL)")
            .bind(&attempt.attemptId).fetch_one(&mut **transaction).await.map_err(database)?;
        if !accepted
            && !(knownRemote && attempt.decision.target.profile.as_deref() == Some("background"))
        {
            if attempt.dispatchEvidence != GatewayDispatchEvidence::NotSent {
                return Err(Fault::new(
                    "gateway.reconcileRequired",
                    "Previous model outcome is unknown; reconcile it before another inference",
                ));
            }
            return Ok(None);
        }
        sqlx::query(&self.sql("UPDATE {table} SET state='running',attempt=? WHERE {owner}=? AND {scope}=? AND kind='model' AND id=? AND result IS NULL"))
            .bind(epoch as i64).bind(owner).bind(scope).bind(&id).execute(&mut **transaction).await.map_err(database)?;
        Ok(Some(armillaryCore::SamplingReservation {
            id,
            tokens: row.get::<i64, _>("reservedTokens") as u64,
        }))
    }
    pub async fn reserveModel(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        request: &Value,
        tokens: u64,
        budget: &Budget,
        attempt: u64,
    ) -> Result<String> {
        let (turns, charged) = self.modelUsage(transaction).await?;
        if turns >= budget.maxTurns {
            return Err(Fault::new("budget.turns", "Agent turn budget exhausted"));
        }
        if tokens == 0 || tokens > 16384 || tokens > budget.maxOutputTokens.saturating_sub(charged)
        {
            return Err(Fault::new(
                "budget.output",
                "Agent reservation exceeds its token budget",
            ));
        }
        let id = (turns + 1).to_string();
        let (owner, scope) = self.keys();
        sqlx::query(&self.sql("INSERT INTO {table}({owner},{scope},id,kind,state,attempt,request,reservedTokens) VALUES(?,?,?,'model','running',?,?,?)"))
            .bind(owner).bind(scope).bind(&id).bind(attempt as i64).bind(encode(request)?).bind(tokens as i64).execute(&mut **transaction).await.map_err(database)?;
        Ok(id)
    }
    /// A model receipt and its transcript projection must commit in the caller's transaction.
    pub async fn commitModel(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        id: &str,
        output: &ModelOutput,
    ) -> Result<u64> {
        let value = json!({"message":output.message,"outputTokens":output.outputTokens});
        armillaryCore::workflow::bounded(&value)?;
        validate("Message", &json!(output.message))
            .map_err(|error| Fault::new("model.invalidMessage", error))?;
        if output.message.role != "assistant" {
            return Err(Fault::new(
                "model.invalidMessage",
                "Model must return an assistant message",
            ));
        }
        let row = self
            .row(transaction, "model", id)
            .await?
            .ok_or_else(|| Fault::new("workflow.reservation", "Model reservation is absent"))?;
        let reserved = row.get::<i64, _>("reservedTokens") as u64;
        if row.get::<String, _>("state") != "running" || output.outputTokens > reserved {
            return Err(Fault::new(
                "workflow.reservation",
                "Model reservation changed or usage exceeded its limit",
            ));
        }
        sqlx::query(&self.sql("UPDATE {table} SET state='completed',result=?,outputTokens=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE sequence=?"))
            .bind(encode(&value)?).bind(output.outputTokens as i64).bind(row.get::<i64, _>("sequence")).execute(&mut **transaction).await.map_err(database)?;
        if let Self::Workflow { job, path } = self {
            crate::gatewayLedger::confirmedWorkflow(transaction, job, path, id, output).await?;
        }
        Ok(reserved)
    }
}
