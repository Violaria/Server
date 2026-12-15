//! Shared durable model/tool receipts. Ownership and lifecycle stay with each journal.
//! SQL identifiers below are selected only from this closed enum, never caller input.
use super::*;
use ArmillaryServerPorts::ModelOutput;

pub(crate) enum ActivityScope<'a> {
    Workflow { Job: &'a str, Path: &'a str },
    Agent { Agent: &'a str, Execution: &'a str },
}
impl ActivityScope<'_> {
    pub fn Keys(&self) -> (&str, &str) {
        match self {
            Self::Workflow { Job, Path } => (Job, Path),
            Self::Agent { Agent, Execution } => (Agent, Execution),
        }
    }
    pub fn Sql(&self, Template: &str) -> String {
        let (Table, Owner, Scope) = match self {
            Self::Workflow { .. } => ("WorkflowActivities", "JobId", "StepPath"),
            Self::Agent { .. } => ("AgentActivities", "AgentId", "ExecutionId"),
        };
        Template
            .replace("{table}", Table)
            .replace("{owner}", Owner)
            .replace("{scope}", Scope)
    }
    fn ReconcileCode(&self) -> &'static str {
        match self {
            Self::Workflow { .. } => "Workflow.ReconcileRequired",
            Self::Agent { .. } => "Agent.ReconcileRequired",
        }
    }
    pub async fn Row(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Kind: &str,
        Id: &str,
    ) -> Result<Option<SqliteRow>> {
        let (Owner, Scope) = self.Keys();
        sqlx::query(
            &self.Sql("SELECT * FROM {table} WHERE {owner}=? AND {scope}=? AND Kind=? AND Id=?"),
        )
        .bind(Owner)
        .bind(Scope)
        .bind(Kind)
        .bind(Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)
    }
    pub fn KnownResult(&self, Row: &SqliteRow, Call: &ToolCall) -> Result<Option<ToolResult>> {
        if Row.get::<String, _>("Request") != Encode(Call)? {
            return Err(Fault::New(
                "Tool.CallConflict",
                "Agent tool call identity changed",
            ));
        }
        if let Some(Saved) = Row.get::<Option<String>, _>("Result") {
            return Decode(&Saved).map(Some);
        }
        if Row.get::<String, _>("SideEffect") != "None" && Row.get::<i64, _>("Dispatched") != 0 {
            return Err(Fault::New(
                self.ReconcileCode(),
                "Dispatched effect needs an investigated result before replay",
            ));
        }
        Ok(None)
    }
    /// `capture` is what the call's tool declares about verbatim memory
    /// capture; it is kept with the record the call first creates.
    pub async fn EnsureCall(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Call: &ToolCall,
        Attempt: u64,
        Capture: bool,
    ) -> Result<Option<ToolResult>> {
        ArmillaryServerPorts::Workflow::Bounded(&json!(Call))?;
        let (Owner, Scope) = self.Keys();
        if let Some(Row) = self.Row(Transaction, "Tool", &Call.Id).await? {
            let Saved = self.KnownResult(&Row, Call)?;
            if Saved.is_none()
                && Row.get::<String, _>("State") == "Interrupted"
                && Row.get::<String, _>("SideEffect") == "None"
            {
                sqlx::query(&self.Sql("UPDATE {table} SET Dispatched=0 WHERE Sequence=?"))
                    .bind(Row.get::<i64, _>("Sequence"))
                    .execute(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            }
            return Ok(Saved);
        }
        let Count: i64 = sqlx::query_scalar(
            &self.Sql("SELECT count(*) FROM {table} WHERE {owner}=? AND {scope}=? AND Kind='Tool'"),
        )
        .bind(Owner)
        .bind(Scope)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Count >= 32 {
            return Err(Fault::New(
                "Tool.Limit",
                "Agent execution exceeds 32 tool calls",
            ));
        }
        sqlx::query(&self.Sql("INSERT INTO {table}({owner},{scope},Id,Kind,State,Attempt,Request,Capture) VALUES(?,?,?,'Tool','Running',?,?,?)"))
            .bind(Owner).bind(Scope).bind(&Call.Id).bind(Attempt as i64).bind(Encode(Call)?).bind(Capture).execute(&mut **Transaction).await.map_err(Database)?;
        Ok(None)
    }
    /// Validate identity and the prepared effect before writing a result, including reconciliation.
    pub fn ValidateReceipt(Row: &SqliteRow, Result: &ToolResult) -> Result<()> {
        ArmillaryServerPorts::Workflow::Bounded(&json!(Result))?;
        let Call: ToolCall = Decode(Row.get("Request"))?;
        ValidateResult(&Call, Result)?;
        if let Some(Receipt) = &Result.Receipt {
            let Preview: Option<ToolPreview> = Row
                .get::<Option<String>, _>("Preview")
                .map(|Encoded| Decode(&Encoded))
                .transpose()?;
            if Preview.as_ref() != Some(Receipt.Preview()) {
                return Err(Fault::New(
                    "Tool.ReceiptMismatch",
                    "Receipt does not match the approved preview",
                ));
            }
        }
        Ok(())
    }
    /// Returns false for an identical durable receipt. A conflicting receipt never overwrites it.
    pub async fn SaveResult(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Result: &ToolResult,
    ) -> Result<bool> {
        let Row = self
            .Row(Transaction, "Tool", &Result.CallId)
            .await?
            .ok_or_else(|| {
                Fault::New(
                    "Tool.MissingIntent",
                    "Tool result requires a durable intent",
                )
            })?;
        Self::ValidateReceipt(&Row, Result)?;
        if let Some(Saved) = Row.get::<Option<String>, _>("Result") {
            if Saved == Encode(Result)? {
                return Ok(false);
            }
            return Err(Fault::New(
                "Tool.ResultConflict",
                "A different tool result is already saved",
            ));
        }
        sqlx::query(&self.Sql("UPDATE {table} SET State='Completed',Result=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Sequence=?"))
            .bind(Encode(Result)?).bind(Row.get::<i64, _>("Sequence")).execute(&mut **Transaction).await.map_err(Database)?;
        if Row.get::<bool, _>("Capture") {
            crate::PrivateMemory::CommittedTool(
                Transaction,
                self,
                &Decode(Row.get("Request"))?,
                Result,
            )
            .await?;
        }
        Ok(true)
    }
    pub async fn ModelUsage(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
    ) -> Result<(u64, u64)> {
        let (Owner, Scope) = self.Keys();
        let Row = sqlx::query(&self.Sql("SELECT count(*) AS Turns,coalesce(sum(coalesce(OutputTokens,ReservedTokens)),0) AS Tokens FROM {table} WHERE {owner}=? AND {scope}=? AND Kind='Model'"))
            .bind(Owner).bind(Scope).fetch_one(&mut **Transaction).await.map_err(Database)?;
        let Selector: i64 = match self {
            Self::Agent { Execution, .. } => sqlx::query_scalar("SELECT coalesce(sum(coalesce(OutputTokens,ReservedTokens)),0) FROM ModelSelectorSamples WHERE AccountId=? AND Released=0")
                .bind(format!("agent:{Execution}")).fetch_one(&mut **Transaction).await.map_err(Database)?,
            Self::Workflow { Job, Path } => sqlx::query_scalar("SELECT coalesce(sum(coalesce(OutputTokens,ReservedTokens)),0) FROM ModelSelectorSamples WHERE WorkflowJob=? AND WorkflowStep=? AND Released=0")
                .bind(Job).bind(Path).fetch_one(&mut **Transaction).await.map_err(Database)?,
        };
        Ok((
            Row.get::<i64, _>("Turns") as u64,
            Row.get::<i64, _>("Tokens") as u64 + Selector as u64,
        ))
    }
    pub async fn PendingModel(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Epoch: u64,
    ) -> Result<Option<ArmillaryServerPorts::SamplingReservation>> {
        let (Owner, Scope) = self.Keys();
        let Row=sqlx::query(&self.Sql("SELECT Id,ReservedTokens FROM {table} WHERE {owner}=? AND {scope}=? AND Kind='Model' AND Result IS NULL ORDER BY Sequence DESC LIMIT 1"))
            .bind(Owner).bind(Scope).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        let Some(Row) = Row else { return Ok(None) };
        let Id: String = Row.get("Id");
        let Attempt:Option<(String,bool)>=match self {
            Self::Agent {Execution,..}=>sqlx::query_as("SELECT a.Body,EXISTS(SELECT 1 FROM GatewayResponses r WHERE r.AttemptId=a.Id) FROM GatewayAttempts a WHERE BudgetAccount=? AND BudgetSample=?")
                .bind(format!("agent:{Execution}")).bind(&Id).fetch_optional(&mut **Transaction).await.map_err(Database)?,
            Self::Workflow {Job,Path}=>sqlx::query_as("SELECT a.Body,EXISTS(SELECT 1 FROM GatewayResponses r WHERE r.AttemptId=a.Id) FROM GatewayAttempts a WHERE WorkflowJob=? AND WorkflowStep=? AND WorkflowSample=?")
                .bind(Job).bind(Path).bind(&Id).fetch_optional(&mut **Transaction).await.map_err(Database)?,
        };
        let Some((Body, Accepted)) = Attempt else {
            return Ok(None);
        };
        let Attempt: GatewayAttempt = Decode(&Body)?;
        let KnownRemote: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayRemoteOperations o JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId JOIN GatewayOperationRequests q ON q.AttemptId=o.AttemptId WHERE o.AttemptId=? AND json_extract(o.Body,'$.CancelReason') IS NULL)")
            .bind(&Attempt.AttemptId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if !Accepted
            && !(KnownRemote
                && (Attempt.Decision.Target.Profile.as_deref() == Some("Background")
                    || Attempt.Decision.Target.Driver == "Armillary"))
        {
            if Attempt.DispatchEvidence != GatewayDispatchEvidence::NotSent {
                return Err(Fault::New(
                    "Gateway.ReconcileRequired",
                    "Previous model outcome is unknown; reconcile it before another inference",
                ));
            }
            return Ok(None);
        }
        sqlx::query(&self.Sql("UPDATE {table} SET State='Running',Attempt=? WHERE {owner}=? AND {scope}=? AND Kind='Model' AND Id=? AND Result IS NULL"))
            .bind(Epoch as i64).bind(Owner).bind(Scope).bind(&Id).execute(&mut **Transaction).await.map_err(Database)?;
        Ok(Some(ArmillaryServerPorts::SamplingReservation {
            Id,
            Tokens: Row.get::<i64, _>("ReservedTokens") as u64,
        }))
    }
    pub async fn ReserveModel(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Request: &Value,
        Tokens: u64,
        Budget: &Budget,
        Attempt: u64,
    ) -> Result<String> {
        let (Turns, Charged) = self.ModelUsage(Transaction).await?;
        if Turns >= Budget.MaxTurns {
            return Err(Fault::New("Budget.Turns", "Agent turn budget exhausted"));
        }
        if Tokens == 0 || Tokens > 16384 || Tokens > Budget.MaxOutputTokens.saturating_sub(Charged)
        {
            return Err(Fault::New(
                "Budget.Output",
                "Agent reservation exceeds its token budget",
            ));
        }
        let Id = (Turns + 1).to_string();
        let (Owner, Scope) = self.Keys();
        sqlx::query(&self.Sql("INSERT INTO {table}({owner},{scope},Id,Kind,State,Attempt,Request,ReservedTokens) VALUES(?,?,?,'Model','Running',?,?,?)"))
            .bind(Owner).bind(Scope).bind(&Id).bind(Attempt as i64).bind(Encode(Request)?).bind(Tokens as i64).execute(&mut **Transaction).await.map_err(Database)?;
        Ok(Id)
    }
    /// A model receipt and its transcript projection must commit in the caller's transaction.
    pub async fn CommitModel(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Id: &str,
        Output: &ModelOutput,
    ) -> Result<u64> {
        let Value = json!({"Message":Output.Message,"OutputTokens":Output.OutputTokens});
        ArmillaryServerPorts::Workflow::Bounded(&Value)?;
        ValidateDocument("Message", &json!(Output.Message))
            .map_err(|Error| Fault::New("Model.InvalidMessage", Error))?;
        if Output.Message.Role != "Assistant" {
            return Err(Fault::New(
                "Model.InvalidMessage",
                "Model must return an assistant message",
            ));
        }
        let Row = self
            .Row(Transaction, "Model", Id)
            .await?
            .ok_or_else(|| Fault::New("Workflow.Reservation", "Model reservation is absent"))?;
        let Reserved = Row.get::<i64, _>("ReservedTokens") as u64;
        if Row.get::<String, _>("State") != "Running" || Output.OutputTokens > Reserved {
            return Err(Fault::New(
                "Workflow.Reservation",
                "Model reservation changed or usage exceeded its limit",
            ));
        }
        sqlx::query(&self.Sql("UPDATE {table} SET State='Completed',Result=?,OutputTokens=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Sequence=?"))
            .bind(Encode(&Value)?).bind(Output.OutputTokens as i64).bind(Row.get::<i64, _>("Sequence")).execute(&mut **Transaction).await.map_err(Database)?;
        if let Self::Workflow { Job, Path } = self {
            crate::GatewayAccounting::ConfirmedWorkflow(Transaction, Job, Path, Id, Output).await?;
        }
        Ok(Reserved)
    }
}
