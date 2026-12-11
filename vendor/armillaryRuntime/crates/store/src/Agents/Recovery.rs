use super::*;
use crate::ActivityLog::ActivityScope;

impl Store {
    pub async fn AgentActivities(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        After: u64,
    ) -> Result<AgentActivityPage> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        let Rows = sqlx::query("SELECT * FROM AgentActivities WHERE AgentId=? AND ExecutionId=? AND Sequence>? ORDER BY Sequence LIMIT 9")
            .bind(Agent).bind(Execution).bind(Cursor(After)?).fetch_all(&mut *Transaction).await.map_err(Database)?;
        let mut Items = Vec::new();
        for Row in Rows.iter().take(8) {
            Items.push(self.AgentActivityView(Session, Agent, Row).await?);
        }
        let NextCursor = PageCursor(Items.last().map(|Value| Value.Sequence.clone()), After);
        Transaction.commit().await.map_err(Database)?;
        Ok(AgentActivityPage {
            Items,
            NextCursor,
            Complete: Rows.len() <= 8,
        })
    }
    async fn AgentActivityView(
        &self,
        Session: &str,
        Agent: &str,
        Row: &SqliteRow,
    ) -> Result<AgentActivity> {
        let Kind: String = Row.get("Kind");
        let State: String = Row.get("State");
        let Effect: String = Row.get("SideEffect");
        let Execution: String = Row.get("ExecutionId");
        let Approval = if let Some(Id) = Row.get::<Option<String>, _>("ApprovalId") {
            Some(self.AgentApproval(Session, Agent, &Execution, &Id).await?)
        } else {
            None
        };
        Ok(AgentActivity {
            Sequence: Row.get::<i64, _>("Sequence").to_string(),
            Id: Row.get("Id"),
            ExecutionId: Execution,
            Kind: Decode(&Encode(&Kind)?)?,
            State: Decode(&Encode(&State)?)?,
            Request: Decode(Row.get("Request"))?,
            Result: Row
                .get::<Option<String>, _>("Result")
                .map(|Value| Decode(&Value))
                .transpose()?,
            ReservedTokens: (Kind == "Model").then(|| Row.get::<i64, _>("ReservedTokens") as u64),
            OutputTokens: Row
                .get::<Option<i64>, _>("OutputTokens")
                .map(|Value| Value as u64),
            StartedAt: Row.get("StartedAt"),
            UpdatedAt: Row.get("UpdatedAt"),
            SideEffect: (Kind == "Tool")
                .then(|| Decode(&Encode(&Effect)?))
                .transpose()?,
            Preview: Row
                .get::<Option<String>, _>("Preview")
                .map(|Value| Decode(&Value))
                .transpose()?,
            Approval,
            ReconciliationRequired: (State == "Interrupted"
                && Effect != "None"
                && Row.get::<i64, _>("Dispatched") == 1
                && Row.get::<Option<String>, _>("Result").is_none())
            .then_some(true),
            ReconciliationNote: Row.get("ReconciliationNote"),
        })
    }
    pub async fn ReconcileAgentActivity(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Request: &AgentReconcileRequest,
    ) -> Result<AgentActivity> {
        self.ReconcileAgentActivityInner(Session, Agent, Execution, None, Request)
            .await
    }
    pub async fn ReconcileAgentActivityKeyed(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Key: &str,
        Request: &AgentReconcileRequest,
    ) -> Result<AgentActivity> {
        self.ReconcileAgentActivityInner(Session, Agent, Execution, Some(Key), Request)
            .await
    }
    async fn ReconcileAgentActivityInner(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Key: Option<&str>,
        Request: &AgentReconcileRequest,
    ) -> Result<AgentActivity> {
        ValidateDocument("AgentReconcileRequest", &json!(Request)).map_err(Agents::Invalid)?;
        if Request.Note.trim().is_empty() {
            return Err(Fault::New(
                "Agent.Invalid",
                "An investigation note is required",
            ));
        }
        for Reference in &Request.Result.Artifacts {
            let Owned = self
                .StoredArtifact(&self.Pool, Session, &Reference.Id)
                .await?;
            if &Owned != Reference {
                return Err(Fault::New(
                    "Artifact.Mismatch",
                    "Result artifact differs from stored identity",
                ));
            }
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let mut ExecutionView =
            ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        let ControlRequest =
            json!({"Operation":"Reconcile","Agent":Agent,"Execution":Execution,"Request":Request});
        if let Some(Key) = Key
            && let Some(Receipt) =
                Controls::ControlReceipt(&mut Transaction, Session, Key, &ControlRequest).await?
        {
            let Sequence = Receipt
                .as_i64()
                .ok_or_else(|| Database("Invalid reconciliation receipt"))?;
            let Row = sqlx::query(
                "SELECT * FROM AgentActivities WHERE Sequence=? AND AgentId=? AND ExecutionId=?",
            )
            .bind(Sequence)
            .bind(Agent)
            .bind(Execution)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            let _Guard = Transaction.Commit().await.map_err(Database)?;
            return self.AgentActivityView(Session, Agent, &Row).await;
        }

        if ExecutionView.State != AgentExecutionState::ReconcileRequired {
            return Err(Fault::New(
                "Agent.ReconcileRequired",
                "Execution must require reconciliation",
            ));
        }
        let Scope = ActivityScope::Agent { Agent, Execution };
        let Row = Scope
            .Row(&mut Transaction, "Tool", &Request.ActivityId)
            .await?
            .ok_or_else(NotFound)?;
        let Unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Agent' AND OwnerId=? AND CallId=?)")
            .bind(Execution).bind(&Request.ActivityId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if !Unresolved {
            return Err(Fault::New(
                "Agent.State",
                "Activity does not require reconciliation",
            ));
        }
        ActivityScope::ValidateReceipt(&Row, &Request.Result)?;
        Scope.SaveResult(&mut Transaction, &Request.Result).await?;
        let Sequence: i64 = Row.get("Sequence");
        sqlx::query("UPDATE AgentActivities SET ReconciliationNote=? WHERE Sequence=?")
            .bind(&Request.Note)
            .bind(Sequence)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Notice(
            &mut Transaction,
            Session,
            "Activity",
            json!({"AgentId":Agent,"ExecutionId":Execution,"Sequence":Sequence.to_string(),"ReconciliationNote":Request.Note}),
        )
        .await?;
        let Unresolved: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Agent' AND OwnerId=?)").bind(Execution).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if !Unresolved {
            let Closed: bool =
                sqlx::query_scalar("SELECT State IN ('Closing','Closed') OR EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?) FROM Sessions WHERE Id=?")
                    .bind(Execution)
                    .bind(Session)
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            ExecutionView.State = if Closed {
                AgentExecutionState::Cancelled
            } else {
                AgentExecutionState::Interrupted
            };
            ExecutionView.UpdatedAt = Now();
            sqlx::query("UPDATE AgentExecutions SET State=?,Body=? WHERE Id=?")
                .bind(Wire(&ExecutionView.State)?)
                .bind(Encode(&ExecutionView)?)
                .bind(Execution)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            if ExecutionView.State == AgentExecutionState::Cancelled {
                crate::Budgets::Close(&mut Transaction, &format!("agent:{}", ExecutionView.Id))
                    .await?;
            }
            Notifications::Publish(&mut Transaction, &ExecutionView).await?;
            Notice(
                &mut Transaction,
                Session,
                "State",
                json!({"AgentId":Agent,"ExecutionId":Execution,"State":ExecutionView.State}),
            )
            .await?;
        }
        let Saved = sqlx::query("SELECT * FROM AgentActivities WHERE Sequence=?")
            .bind(Sequence)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if let Some(Key) = Key {
            Controls::SaveControl(
                &mut Transaction,
                Session,
                Key,
                &ControlRequest,
                &json!(Sequence),
            )
            .await?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.AgentActivityView(Session, Agent, &Saved).await
    }
}
