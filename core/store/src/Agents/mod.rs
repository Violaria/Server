//! Durable general Agent records. Dispatch remains a Host responsibility.
use super::*;
use ArmillaryServerPorts::Agents;
use chrono::{DateTime, SecondsFormat, Utc};
mod Admission;
mod AgentWrites;
pub(crate) mod Approvals;
mod Controls;
mod Inbox;
pub(crate) mod Notifications;
mod Recovery;
mod Teams;
pub use Teams::TeamMember;

/// The Agent's model context: the summary of its latest compaction followed by the
/// messages after it, or the whole transcript before any compaction.
pub(crate) async fn Projection(
    Transaction: &mut Transaction<'_, Sqlite>,
    Agent: &str,
) -> Result<Vec<Message>> {
    let Latest: Option<(i64, String)> = sqlx::query_as(
        "SELECT ThroughOrdinal,Body FROM AgentCompactions WHERE AgentId=? ORDER BY Sequence DESC LIMIT 1",
    )
    .bind(Agent)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    let (Through, mut Messages) = match Latest {
        Some((Through, Body)) => (Through, crate::Compaction::AfterCompaction(&Decode(&Body)?)),
        None => (0, vec![]),
    };
    let Rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM AgentMessages WHERE AgentId=? AND Ordinal>? ORDER BY Ordinal",
    )
    .bind(Agent)
    .bind(Through)
    .fetch_all(&mut **Transaction)
    .await
    .map_err(Database)?;
    for Row in Rows {
        Messages.push(Decode(&Row)?);
    }
    Ok(Messages)
}

fn Now() -> String {
    Instant().to_rfc3339_opts(SecondsFormat::Millis, true)
}
fn Instant() -> DateTime<Utc> {
    std::time::SystemTime::now().into()
}
fn NotFound() -> Fault {
    Fault::New(
        "Agent.NotFound",
        "Agent record is absent or belongs to another Session",
    )
}
fn Key(Key: &str) -> Result<()> {
    if Key.is_empty() || Key.len() > crate::Limits::IdempotencyKeyBytes {
        return Err(Agents::Invalid(format!(
            "Idempotency key must contain 1 to {} bytes",
            crate::Limits::IdempotencyKeyBytes
        )));
    }
    Ok(())
}
async fn OriginKey(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Origin: &AgentOrigin,
) -> Result<Option<String>> {
    Ok(match Origin {
        AgentOrigin::Run(Origin) => {
            Some(crate::Budgets::RunAccount(Transaction, Session, &Origin.RunId).await?)
        }
        AgentOrigin::Execution(Origin) => Some(format!("agent:{}", Origin.ExecutionId)),
        AgentOrigin::Host(_) => None,
    })
}
fn OriginParts(Origin: &AgentOrigin) -> (&str, Option<&str>) {
    match Origin {
        AgentOrigin::Run(Origin) => ("Run", Some(&Origin.RunId)),
        AgentOrigin::Execution(Origin) => ("Execution", Some(&Origin.ExecutionId)),
        AgentOrigin::Host(_) => ("Host", None),
    }
}
fn Cursor(Value: u64) -> Result<i64> {
    i64::try_from(Value)
        .map_err(|_| Fault::New("Agent.Cursor", "Cursor exceeds the storage sequence range"))
}
async fn SessionTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Active: bool,
) -> Result<SessionSnapshot> {
    let Row = sqlx::query("SELECT State,Snapshot FROM Sessions WHERE Id=?")
        .bind(Session)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(NotFound)?;
    let State: String = Row.get("State");
    if State == "Closed" || State == "Closing" || (Active && State != "Active") {
        return Err(Fault::New(
            "Agent.State",
            "Session does not permit this Agent operation",
        ));
    }
    if Active {
        crate::SandboxSessions::Current(Transaction, Session).await?;
    }
    Decode(Row.get("Snapshot"))
}
async fn AgentTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Agent: &str,
) -> Result<(AgentIdentity, SessionSnapshot)> {
    let Row = sqlx::query("SELECT Body,Snapshot FROM Agents WHERE Id=? AND SessionId=?")
        .bind(Agent)
        .bind(Session)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(NotFound)?;
    Ok((Decode(Row.get("Body"))?, Decode(Row.get("Snapshot"))?))
}
async fn ExecutionTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Agent: &str,
    Execution: &str,
) -> Result<AgentExecution> {
    let Body: String = sqlx::query_scalar(
        "SELECT Body FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=?",
    )
    .bind(Execution)
    .bind(Agent)
    .bind(Session)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?
    .ok_or_else(NotFound)?;
    ExecutionUsage(Transaction, Decode(&Body)?).await
}
async fn ExecutionUsage(
    Transaction: &mut Transaction<'_, Sqlite>,
    mut View: AgentExecution,
) -> Result<AgentExecution> {
    let Row = sqlx::query("SELECT Turns,OwnTokens,ReservedTokens,DelegatedTokens FROM AgentBudgetAccounts WHERE Id=? AND SessionId=?")
        .bind(format!("agent:{}", View.Id)).bind(&View.SessionId).fetch_optional(&mut **Transaction).await.map_err(Database)?
        .ok_or_else(|| Fault::New("Agent.Budget", "Execution budget account is missing"))?;
    View.Usage = AgentBudgetUsage {
        Turns: Row.get::<i64, _>("Turns") as u64,
        OwnTokens: Row.get::<i64, _>("OwnTokens") as u64,
        ReservedTokens: Row.get::<i64, _>("ReservedTokens") as u64,
        DelegatedTokens: Row.get::<i64, _>("DelegatedTokens") as u64,
    };
    let Compaction: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM AgentCompactions WHERE ExecutionId=? ORDER BY Sequence DESC LIMIT 1",
    )
    .bind(&View.Id)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    View.Compaction = Compaction.as_deref().map(Decode).transpose()?;
    Ok(View)
}
async fn Notice(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Kind: &str,
    Body: Value,
) -> Result<()> {
    EventTransaction(
        Transaction,
        Session,
        None,
        None,
        &format!("Extension.Agent.{Kind}"),
        Body,
    )
    .await
}
pub(crate) async fn AppendMessage(
    Transaction: &mut Transaction<'_, Sqlite>,
    Agent: &str,
    Execution: &str,
    Message: &Message,
    Limit: u64,
) -> Result<()> {
    ValidateDocument("Message", &json!(Message)).map_err(Agents::Invalid)?;
    if Message.Native.is_some() {
        let Session: String = sqlx::query_scalar("SELECT SessionId FROM Agents WHERE Id=?")
            .bind(Agent)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        crate::Native::ValidateTransaction(Transaction, &Session, Message).await?;
    }
    let Body = Encode(Message)?;
    let Previous: Option<String> =
        sqlx::query_scalar("SELECT Body FROM AgentMessages WHERE AgentId=? AND Id=?")
            .bind(Agent)
            .bind(&Message.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    if let Some(Previous) = Previous {
        return if Previous == Body {
            Ok(())
        } else {
            Err(Agents::Invalid("Agent message identity changed"))
        };
    }
    let Used: i64 = sqlx::query_scalar(
        "SELECT coalesce(sum(length(CAST(Body AS BLOB))),0) FROM AgentMessages WHERE AgentId=?",
    )
    .bind(Agent)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if Used as u64 + Body.len() as u64 > Limit {
        return Err(Fault::New(
            "Agent.TranscriptLimit",
            "Agent transcript exceeds its configured byte limit",
        ));
    }
    sqlx::query("INSERT INTO AgentMessages(AgentId,ExecutionId,Id,Body) VALUES(?,?,?,?)")
        .bind(Agent)
        .bind(Execution)
        .bind(&Message.Id)
        .bind(Body)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    crate::PrivateMemory::AgentMessage(Transaction, Agent, Execution, Message).await?;
    Ok(())
}

async fn RequeueApprovalTurn(
    Tx: &mut Transaction<'_, Sqlite>,
    View: &mut AgentExecution,
) -> Result<bool> {
    let Eligible:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentApprovalTurns t JOIN AgentExecutions e ON e.Id=t.ExecutionId JOIN Sessions s ON s.Id=e.SessionId JOIN AgentApprovals a ON a.ExecutionId=e.Id AND a.CallId=t.CallId AND a.Epoch=e.Epoch WHERE t.ExecutionId=? AND e.State IN ('Running','Queued','Paused','WaitingApproval') AND s.State IN ('Active','Pausing','Paused') AND a.State!='Expired' AND NOT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=e.Id) AND NOT EXISTS(SELECT 1 FROM AgentActivities x WHERE x.ExecutionId=e.Id AND x.Dispatched=1 AND x.Result IS NULL))")
        .bind(&View.Id).fetch_one(&mut **Tx).await.map_err(Database)?;
    if !Eligible || DateTime::parse_from_rfc3339(&View.DeadlineAt).map_err(Database)? <= Instant() {
        return Ok(false);
    }
    View.State = AgentExecutionState::Queued;
    View.UpdatedAt = Now();
    sqlx::query("UPDATE ExecutionApprovals SET Epoch=Epoch+1 WHERE ExecutionId=? AND Epoch=(SELECT Epoch FROM AgentExecutions WHERE Id=?) AND Consumed=0 AND State!='Expired'").bind(&View.Id).bind(&View.Id).execute(&mut **Tx).await.map_err(Database)?;
    sqlx::query("UPDATE AgentExecutions SET State='Queued',Body=?,Epoch=Epoch+1 WHERE Id=?")
        .bind(Encode(View)?)
        .bind(&View.Id)
        .execute(&mut **Tx)
        .await
        .map_err(Database)?;
    Notice(Tx,&View.SessionId,"State",json!({"AgentId":View.AgentId,"ExecutionId":View.Id,"State":"Queued","Reason":"ApprovalRecovery"})).await?;
    Ok(true)
}

impl Store {
    pub async fn HasParkedAgentTurn(&self, Execution: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentApprovalTurns WHERE ExecutionId=?)")
            .bind(Execution)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)
    }
    /// Durable dispatch claim. The Host must then attach its cancellation control
    /// and journal before any model/tool call; this method alone does not execute.
    pub async fn ClaimAgentExecution(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
    ) -> Result<AgentExecution> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Parked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM AgentApprovalTurns WHERE ExecutionId=?)",
        )
        .bind(Execution)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        SessionTransaction(&mut Transaction, Session, !Parked).await?;
        if sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM SandboxSessions WHERE SessionId=?)",
        )
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?
        {
            crate::RunEffects::AgentCaller(&mut Transaction, Execution).await?;
        }
        let mut View = ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        Controls::OriginLive(&mut Transaction, Session, &View.Origin).await?;
        let Stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
                .bind(Execution)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Stopped {
            return Err(Fault::Cancelled());
        }
        if View.State != AgentExecutionState::Queued {
            return Err(Fault::New(
                "Agent.State",
                "Execution is not queued for dispatch",
            ));
        }
        if DateTime::parse_from_rfc3339(&View.DeadlineAt).map_err(Database)? <= Instant() {
            return Err(Fault::New("Agent.Budget", "Execution deadline has expired"));
        }
        let ParentState: Option<String> = match &View.Origin {
            AgentOrigin::Host(_) => None,
            AgentOrigin::Run(Origin) => Some(sqlx::query_scalar("SELECT State FROM Runs WHERE Id=? AND SessionId=? AND NOT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=Runs.Id)")
                .bind(&Origin.RunId).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(NotFound)?),
            AgentOrigin::Execution(Origin) => Some(sqlx::query_scalar("SELECT State FROM AgentExecutions WHERE Id=? AND SessionId=?")
                .bind(&Origin.ExecutionId).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(NotFound)?),
        };
        if ParentState.as_deref().is_some_and(|State| {
            !matches!(
                State,
                "Running" | "Completed" | "WaitingApproval" | "AwaitingPermission"
            )
        }) {
            return Err(Fault::New(
                "Agent.State",
                "Origin no longer permits child dispatch",
            ));
        }
        View.State = AgentExecutionState::Running;
        View.UpdatedAt = Now();
        sqlx::query(
            "UPDATE AgentExecutions SET State='Running',Body=? WHERE Id=? AND State='Queued'",
        )
        .bind(Encode(&View)?)
        .bind(Execution)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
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

    pub(super) async fn RecoverAgentRecords(&self) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Rows = sqlx::query("SELECT e.Body,s.State AS SessionState FROM AgentExecutions e JOIN Sessions s ON s.Id=e.SessionId WHERE e.State IN ('Queued','Running','WaitingApproval','Paused')")
            .fetch_all(&mut **Transaction).await.map_err(Database)?;
        for Row in Rows {
            let mut View: AgentExecution = Decode(Row.get("Body"))?;
            if RequeueApprovalTurn(&mut Transaction, &mut View).await? {
                continue;
            }
            let Unknown: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Agent' AND OwnerId=?)")
                .bind(&View.Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
            sqlx::query("UPDATE AgentActivities SET State='Interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE ExecutionId=? AND State='Running'").bind(&View.Id).execute(&mut **Transaction).await.map_err(Database)?;
            sqlx::query("UPDATE ExecutionApprovals SET State='Expired' WHERE OwnerKind='Agent' AND ExecutionId=? AND Consumed=0 AND State IN ('Pending','Approved')").bind(&View.Id).execute(&mut **Transaction).await.map_err(Database)?;
            let Stopped: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)",
            )
            .bind(&View.Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            View.State = if Unknown {
                AgentExecutionState::ReconcileRequired
            } else if Stopped
                || matches!(
                    Row.get::<String, _>("SessionState").as_str(),
                    "Closing" | "Closed"
                )
            {
                AgentExecutionState::Cancelled
            } else if DateTime::parse_from_rfc3339(&View.DeadlineAt).map_err(Database)? <= Instant()
            {
                let Error = Fault::New(
                    "Budget.Timeout",
                    "Execution's original deadline has expired",
                );
                View.Error = Some(Error.ErrorInfo(&View.Id));
                AgentExecutionState::Failed
            } else {
                AgentExecutionState::Interrupted
            };
            View.UpdatedAt = Now();
            sqlx::query("UPDATE AgentExecutions SET State=?,Body=?,Epoch=Epoch+1 WHERE Id=?")
                .bind(Wire(&View.State)?)
                .bind(Encode(&View)?)
                .bind(&View.Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            if matches!(
                View.State,
                AgentExecutionState::Cancelled | AgentExecutionState::Failed
            ) {
                crate::Budgets::Close(&mut Transaction, &format!("agent:{}", View.Id)).await?;
            }
            Notifications::Publish(&mut Transaction, &View).await?;
            Notice(
                &mut Transaction,
                &View.SessionId,
                "State",
                json!({"AgentId":View.AgentId,"ExecutionId":View.Id,"State":View.State}),
            )
            .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }

    pub async fn Agent(&self, Session: &str, Agent: &str) -> Result<AgentView> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let (Identity, _) = AgentTransaction(&mut Transaction, Session, Agent).await?;
        let Execution: Option<String> = sqlx::query_scalar(
            "SELECT Body FROM AgentExecutions WHERE AgentId=? ORDER BY Ordinal DESC LIMIT 1",
        )
        .bind(Agent)
        .fetch_optional(&mut *Transaction)
        .await
        .map_err(Database)?;
        let Execution = match Execution {
            Some(Body) => Some(ExecutionUsage(&mut Transaction, Decode(&Body)?).await?),
            None => None,
        };
        Transaction.commit().await.map_err(Database)?;
        Ok(AgentView {
            Identity,
            Execution,
        })
    }
    pub async fn Agents(&self, Session: &str) -> Result<AgentList> {
        self.Session(Session).await?;
        let Ids: Vec<String> =
            sqlx::query_scalar("SELECT Id FROM Agents WHERE SessionId=? ORDER BY Id LIMIT 32")
                .bind(Session)
                .fetch_all(&self.Pool)
                .await
                .map_err(Database)?;
        let mut Items = Vec::new();
        for Id in Ids {
            Items.push(self.Agent(Session, &Id).await?);
        }
        Ok(AgentList { Items })
    }
    pub async fn AgentExecution(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
    ) -> Result<AgentExecution> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let View = ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(View)
    }
    pub async fn AgentExecutions(
        &self,
        Session: &str,
        Agent: &str,
        After: u64,
    ) -> Result<AgentExecutionPage> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        AgentTransaction(&mut Transaction, Session, Agent).await?;
        let Rows = sqlx::query("SELECT Ordinal,Body FROM AgentExecutions WHERE AgentId=? AND Ordinal>? ORDER BY Ordinal LIMIT 17")
            .bind(Agent).bind(Cursor(After)?).fetch_all(&mut *Transaction).await.map_err(Database)?;
        let mut Items = Vec::new();
        for Row in Rows.iter().take(16) {
            Items.push(ExecutionUsage(&mut Transaction, Decode(Row.get("Body"))?).await?);
        }
        let Last = Rows.iter().take(16).next_back();
        let NextCursor = PageCursor(
            Last.map(|Row| Row.get::<i64, _>("Ordinal").to_string()),
            After,
        );
        Transaction.commit().await.map_err(Database)?;
        Ok(AgentExecutionPage {
            Items,
            NextCursor,
            Complete: Rows.len() <= 16,
        })
    }
    pub async fn AgentTranscript(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        After: u64,
    ) -> Result<AgentTranscriptPage> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        let Rows = sqlx::query("SELECT Ordinal,Body FROM AgentMessages WHERE AgentId=? AND ExecutionId=? AND Ordinal>? ORDER BY Ordinal LIMIT 33")
            .bind(Agent).bind(Execution).bind(Cursor(After)?).fetch_all(&mut *Transaction).await.map_err(Database)?;
        let Items = Rows
            .iter()
            .take(32)
            .map(|Row| Decode(Row.get("Body")))
            .collect::<Result<Vec<_>>>()?;
        let Last = Rows.iter().take(32).next_back();
        let NextCursor = PageCursor(
            Last.map(|Row| Row.get::<i64, _>("Ordinal").to_string()),
            After,
        );
        Transaction.commit().await.map_err(Database)?;
        Ok(AgentTranscriptPage {
            Items,
            NextCursor,
            Complete: Rows.len() <= 32,
        })
    }
}

/// Gateway uses the same lineage/deadline semantics as the owning Agent journal.
pub(crate) async fn AuthorizeGateway(
    Transaction: &mut Transaction<'_, Sqlite>,
    Owner: &GatewayAgentOwner,
    Epoch: u64,
) -> Result<()> {
    let Actual: i64 = sqlx::query_scalar(
        "SELECT Epoch FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=?",
    )
    .bind(&Owner.ExecutionId)
    .bind(&Owner.AgentId)
    .bind(&Owner.SessionId)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if Actual as u64 != Epoch {
        return Err(Fault::New(
            "Gateway.ExecutionFence",
            "Agent execution epoch has changed",
        ));
    }
    let View = ExecutionTransaction(
        Transaction,
        &Owner.SessionId,
        &Owner.AgentId,
        &Owner.ExecutionId,
    )
    .await?;
    Controls::OriginLive(Transaction, &Owner.SessionId, &View.Origin).await?;
    if DateTime::parse_from_rfc3339(&View.DeadlineAt).map_err(Database)? <= Instant() {
        return Err(Fault::New("Agent.Budget", "Execution deadline expired"));
    }
    Ok(())
}
