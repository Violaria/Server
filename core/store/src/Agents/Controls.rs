use super::*;

pub(super) async fn ControlReceipt(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    KeyValue: &str,
    Request: &Value,
) -> Result<Option<Value>> {
    Key(KeyValue)?;
    if sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM AgentAcceptances WHERE SessionId=? AND IdemKey=?)",
    )
    .bind(Session)
    .bind(KeyValue)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?
    {
        return Err(Fault::New(
            "Agent.IdempotencyConflict",
            "Key already belongs to an Agent acceptance",
        ));
    }
    let Row =
        sqlx::query("SELECT RequestHash,Body FROM AgentControls WHERE SessionId=? AND IdemKey=?")
            .bind(Session)
            .bind(KeyValue)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Row.map(|Row| {
        if Row.get::<String, _>("RequestHash") != Digest(Encode(Request)?.as_bytes()) {
            return Err(Fault::New(
                "Agent.IdempotencyConflict",
                "Control key has another operation or payload",
            ));
        }
        Decode(Row.get("Body"))
    })
    .transpose()
}
pub(super) async fn SaveControl(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Key: &str,
    Request: &Value,
    Result: &Value,
) -> Result<()> {
    sqlx::query("INSERT INTO AgentControls(SessionId,IdemKey,RequestHash,Body) VALUES(?,?,?,?)")
        .bind(Session)
        .bind(Key)
        .bind(Digest(Encode(Request)?.as_bytes()))
        .bind(Encode(Result)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}

pub(super) async fn OriginLive(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Origin: &AgentOrigin,
) -> Result<()> {
    let Permitted = match Origin {
        AgentOrigin::Host(_) => true,
        AgentOrigin::Run(Origin) => sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM Runs WHERE Id=? AND SessionId=? AND State IN ('Running','Completed','AwaitingPermission') AND NOT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=Runs.Id))")
            .bind(&Origin.RunId).bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?,
        AgentOrigin::Execution(Origin) => sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM AgentExecutions WHERE Id=? AND SessionId=? AND State IN ('Running','Completed','WaitingApproval') AND NOT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=AgentExecutions.Id))")
            .bind(&Origin.ExecutionId).bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?,
    };
    if !Permitted {
        return Err(Fault::New(
            "Agent.State",
            "Origin no longer permits child execution",
        ));
    }
    Ok(())
}

impl Store {
    pub async fn LookupAgentRecovery(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Key: &str,
    ) -> Result<Option<AgentExecution>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        ControlReceipt(
            &mut Transaction,
            Session,
            Key,
            &json!({"Operation":"Recover","Agent":Agent,"Execution":Execution}),
        )
        .await?
        .map(|Value| serde_json::from_value(Value).map_err(Database))
        .transpose()
    }
    /// Explicit recovery reuses the execution/account. It never treats a message
    /// as permission to clear interruption, a stop intent or an unknown effect.
    pub async fn RecoverAgentExecution(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Key: &str,
    ) -> Result<AgentExecution> {
        let Request = json!({"Operation":"Recover","Agent":Agent,"Execution":Execution});
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        if let Some(Receipt) = ControlReceipt(&mut Transaction, Session, Key, &Request).await? {
            return serde_json::from_value(Receipt).map_err(Database);
        }
        SessionTransaction(&mut Transaction, Session, true).await?;
        let mut View = ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        if View.State == AgentExecutionState::ReconcileRequired {
            return Err(Fault::New(
                "Agent.ReconcileRequired",
                "Reconcile unknown effects before recovery",
            ));
        }
        if View.State != AgentExecutionState::Interrupted {
            return Err(Fault::New(
                "Agent.State",
                "Only an interrupted execution can be recovered",
            ));
        }
        OriginLive(&mut Transaction, Session, &View.Origin).await?;
        let Stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
                .bind(Execution)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Stopped {
            return Err(Fault::New(
                "Agent.State",
                "Stopped execution cannot be recovered",
            ));
        }
        let Budget = crate::Budgets::State(&mut Transaction, &format!("agent:{Execution}")).await?;
        Budget.Deadline()?;
        // Confirmed final replies/tools may finish even when all tokens were used.
        View.State = AgentExecutionState::Queued;
        View.UpdatedAt = Now();
        sqlx::query("UPDATE AgentExecutions SET State='Queued',Body=?,Epoch=Epoch+1 WHERE Id=?")
            .bind(Encode(&View)?)
            .bind(Execution)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        SaveControl(&mut Transaction, Session, Key, &Request, &json!(View)).await?;
        Notice(
            &mut Transaction,
            Session,
            "State",
            json!({"AgentId":Agent,"ExecutionId":Execution,"State":View.State}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(View)
    }

    /// Record the entire execution tree before touching in-memory controls.
    /// Failed/closed origins remain fenced across process exit.
    pub async fn RequestAgentStop(
        &self,
        Session: &str,
        Agent: &str,
        Key: &str,
    ) -> Result<Vec<String>> {
        let Request = json!({"Operation":"Stop","Agent":Agent});
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        AgentTransaction(&mut Transaction, Session, Agent).await?;
        if let Some(Receipt) = ControlReceipt(&mut Transaction, Session, Key, &Request).await? {
            return serde_json::from_value(Receipt).map_err(Database);
        }
        let Roots: Vec<String> =
            sqlx::query_scalar("SELECT Id FROM AgentExecutions WHERE AgentId=?")
                .bind(Agent)
                .fetch_all(&mut **Transaction)
                .await
                .map_err(Database)?;
        let mut Affected = Vec::new();
        for Root in Roots {
            Affected.extend(StopTree(&mut Transaction, Session, "Execution", &Root, true).await?);
        }
        Affected.sort();
        Affected.dedup();
        SaveControl(&mut Transaction, Session, Key, &Request, &json!(Affected)).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Affected)
    }
    pub async fn StopOriginAgents(
        &self,
        Session: &str,
        Kind: &str,
        Origin: &str,
    ) -> Result<Vec<String>> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Ids = StopTree(&mut Transaction, Session, Kind, Origin, false).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Ids)
    }
    pub async fn StopSessionAgents(&self, Session: &str) -> Result<Vec<String>> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        self.Session(Session).await?;
        let Ids: Vec<String> = sqlx::query_scalar("SELECT Id FROM AgentExecutions WHERE SessionId=? AND State NOT IN ('Completed','Failed','Cancelled')")
            .bind(Session).fetch_all(&mut **Transaction).await.map_err(Database)?;
        for Id in &Ids {
            RecordStop(&mut Transaction, Id).await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Ids)
    }
    pub async fn AgentExecutionStopped(&self, Execution: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
            .bind(Execution)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)
    }
    /// Queued executions in admission order, keyed by execution ID.
    pub async fn QueuedAgents(&self) -> Result<Vec<ScanRow<AgentExecution>>> {
        let Rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT Id,Body FROM AgentExecutions WHERE State='Queued' ORDER BY Ordinal LIMIT 128",
        )
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(Rows
            .into_iter()
            .map(|(Key, Body)| ScanRow {
                Key,
                Record: Decode(&Body),
            })
            .collect())
    }
    pub async fn AgentExecutionSnapshot(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
    ) -> Result<SessionSnapshot> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let (_, mut Snapshot) = AgentTransaction(&mut Transaction, Session, Agent).await?;
        let View = ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        Snapshot.Recipe.Budget = Budget {
            MaxTurns: View.Budget.MaxTurns,
            MaxOutputTokens: View.Budget.MaxOutputTokens,
            TimeoutSeconds: View.Budget.TimeoutSeconds,
        };
        ArmillaryServerPorts::MemoryAccessRules::Agent(&mut Snapshot, Agent, Execution);
        Ok(Snapshot)
    }
}
async fn RecordStop(Transaction: &mut Transaction<'_, Sqlite>, Execution: &str) -> Result<()> {
    sqlx::query("INSERT OR IGNORE INTO AgentStopIntents(ExecutionId) VALUES(?)")
        .bind(Execution)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
async fn StopTree(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Kind: &str,
    Root: &str,
    IncludeRoot: bool,
) -> Result<Vec<String>> {
    let Ids: Vec<String> = sqlx::query_scalar("WITH RECURSIVE tree(Id) AS (SELECT Id FROM AgentExecutions WHERE SessionId=? AND ((OriginKind=? AND OriginId=?) OR (? AND Id=?)) UNION SELECT e.Id FROM AgentExecutions e JOIN tree t ON e.OriginKind='Execution' AND e.OriginId=t.Id WHERE e.SessionId=?) SELECT e.Id FROM AgentExecutions e JOIN tree t ON e.Id=t.Id WHERE e.State NOT IN ('Completed','Failed','Cancelled')")
        .bind(Session).bind(Kind).bind(Root).bind(IncludeRoot).bind(Root).bind(Session)
        .fetch_all(&mut **Transaction).await.map_err(Database)?;
    for Id in &Ids {
        RecordStop(Transaction, Id).await?;
    }
    Ok(Ids)
}
