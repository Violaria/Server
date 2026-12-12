use super::AgentWrites::SessionAgentJournal;
use super::*;

pub(crate) fn View(Row: &SqliteRow) -> Result<AgentApprovalView> {
    let Body: Value = Decode(Row.get("Body"))?;
    let (Decider, Judgment) = crate::ApprovalModes::RowDecision(Row)?;
    let (Call, Status) = (Decode(Row.get("Body"))?, Row.get::<String, _>("State"));
    let (Preview, Hook) = (StoredPreview(&Body)?, crate::Hooks::RowNotice(Row)?);
    let Request = crate::PermissionRules::Request {
        Call: &Call,
        Preview: Preview.as_ref(),
        Hook: Hook.as_ref(),
    };
    Ok(AgentApprovalView {
        SuggestedRules: Request.Suggestion(&Status),
        Id: Row.get("Id"),
        SessionId: Row.get("SessionId"),
        AgentId: Row.get("AgentId"),
        ExecutionId: Row.get("ExecutionId"),
        Epoch: Row.get::<i64, _>("Epoch") as u64,
        Call,
        Status,
        Preview,
        Decider,
        Judgment,
        Hook,
    })
}
impl Store {
    pub async fn AgentApproval(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Id: &str,
    ) -> Result<AgentApprovalView> {
        let Row = sqlx::query("SELECT * FROM AgentApprovals WHERE Id=? AND SessionId=? AND AgentId=? AND ExecutionId=?")
            .bind(Id).bind(Session).bind(Agent).bind(Execution).fetch_optional(&self.Pool).await.map_err(Database)?.ok_or_else(NotFound)?;
        View(&Row)
    }
    pub async fn DecideAgentApproval(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
        Id: &str,
        Request: &ApprovalDecision,
        Grant: Option<&RuleGrant<'_>>,
    ) -> Result<AgentApprovalView> {
        let Decision = Request.Decision.as_str();
        let PreviewDigest = Request.PreviewDigest.as_deref();
        if !["Approve", "Deny"].contains(&Decision) {
            return Err(Fault::New("Approval.Decision", "Expected approve or deny"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        SessionTransaction(&mut Transaction, Session, false).await?;
        let ExecutionView =
            ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        if !matches!(
            ExecutionView.State,
            AgentExecutionState::Running | AgentExecutionState::Queued
        ) || DateTime::parse_from_rfc3339(&ExecutionView.DeadlineAt).map_err(Database)?
            <= Instant()
        {
            return Err(Fault::New(
                "Approval.Expired",
                "Approval execution is inactive or expired",
            ));
        }
        let Row = sqlx::query("SELECT a.* FROM AgentApprovals a JOIN AgentExecutions e ON e.Id=a.ExecutionId AND e.AgentId=a.AgentId AND e.SessionId=a.SessionId AND e.Epoch=a.Epoch WHERE a.Id=? AND a.SessionId=? AND a.AgentId=? AND a.ExecutionId=? AND a.State='Pending' AND a.Consumed=0 AND NOT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=e.Id) AND (e.State='Running' OR EXISTS(SELECT 1 FROM AgentApprovalTurns t WHERE t.ExecutionId=e.Id AND t.CallId=a.CallId))")
            .bind(Id).bind(Session).bind(Agent).bind(Execution).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(|| Fault::New("Approval.Expired", "Approval no longer belongs to this live execution"))?;
        let mut Value = View(&Row)?;
        if Decision == "Approve"
            && Value
                .Preview
                .as_ref()
                .is_some_and(|Preview| Some(Preview.Digest()) != PreviewDigest)
        {
            return Err(Fault::New(
                "Approval.PreviewMismatch",
                "Approval must acknowledge the displayed preview digest",
            ));
        }
        let Suggestion = Value.SuggestedRules.take();
        Value.Status = if Decision == "Approve" {
            "Approved"
        } else {
            "Denied"
        }
        .into();
        Value.Decider = crate::ApprovalModes::ManualDecider()?;
        sqlx::query(
            "UPDATE ExecutionApprovals SET Decider=?,State=? WHERE OwnerKind='Agent' AND Id=?",
        )
        .bind(Value.Decider.as_ref().map(Encode).transpose()?)
        .bind(&Value.Status)
        .bind(Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Notice(&mut Transaction, Session, "Approval.Decided", json!(Value)).await?;
        if let Some(Grant) = Grant.filter(|_| Decision == "Approve") {
            crate::PermissionRules::GrantTransaction(&mut Transaction, Session, Suggestion, Grant)
                .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Value)
    }
}
impl SessionAgentJournal {
    pub(super) async fn RequestApproval(
        &self,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Attributes: &ToolAttributes,
        Notes: ArmillaryServerPorts::ApprovalNotes<'_>,
        Cancel: &CancellationToken,
        Turn: Option<(&SessionSnapshot, &[ToolCall])>,
    ) -> Result<bool> {
        let Hook = Notes.Hook;
        Attributes.RequireDelegable(&Call.Name)?;
        let Body = PreparedBody(Call, Preview)?;
        ArmillaryServerPorts::Workflow::Bounded(&Body)?;
        let Effect = &self
            .Snapshot
            .ToolDefinitions
            .iter()
            .find(|Definition| Definition.Name == Call.Name)
            .ok_or_else(|| Fault::New("Agent.Permission", "Tool is not pinned"))?
            .SideEffect;
        if Attributes.GatesDelegatedEffect(Effect) && Preview.is_none() {
            return Err(Fault::New(
                "Agent.Preview",
                "Effect requires a prepared preview",
            ));
        }
        let Key = loop {
            self.Ready().await?;
            let mut Transaction = self
                .Store
                .Write
                .Begin(&self.Store.Pool)
                .await
                .map_err(Database)?;
            if let Err(Error) = self.Guard(&mut Transaction).await {
                if Error.Code == "Agent.Paused" {
                    continue;
                }
                return Err(Error);
            }
            if self
                .Scope()
                .EnsureCall(&mut Transaction, Call, self.Epoch, Attributes.Capture)
                .await?
                .is_some()
            {
                return Err(Fault::New(
                    "Agent.State",
                    "Confirmed tool result must be reused without approval",
                ));
            }
            if let Some((Snapshot, Calls)) = Turn {
                sqlx::query("INSERT INTO AgentApprovalTurns(ExecutionId,CallId,Calls,Snapshot) VALUES(?,?,?,?) ON CONFLICT(ExecutionId) DO UPDATE SET CallId=excluded.CallId,Calls=excluded.Calls,Snapshot=excluded.Snapshot")
                    .bind(&self.Execution).bind(&Call.Id).bind(Encode(&Calls)?).bind(Encode(Snapshot)?).execute(&mut **Transaction).await.map_err(Database)?;
            }
            let Prior=sqlx::query("SELECT Id,Body,State,Hook FROM AgentApprovals WHERE AgentId=? AND ExecutionId=? AND CallId=? AND Epoch=? AND State!='Expired'")
                .bind(&self.Agent).bind(&self.Execution).bind(&Call.Id).bind(self.Epoch as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?;
            let Stale = Prior.is_some();
            if let Some(Row) = Prior {
                let Key: String = Row.get("Id");
                if Row.get::<&str, _>("State") == "Denied"
                    || (Row.get::<String, _>("Body") == Encode(&Body)?
                        && crate::Hooks::RowNotice(&Row)?.as_ref() == Hook)
                {
                    Transaction.Commit().await.map_err(Database)?;
                    break Key;
                }
                sqlx::query(
                    "UPDATE ExecutionApprovals SET State='Expired' WHERE Id=? AND Consumed=0",
                )
                .bind(&Key)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            }
            let Key = Id();
            let Request = crate::PermissionRules::Request {
                Call,
                Preview,
                Hook,
            };
            let Raised = crate::ApprovalModes::Raised(
                &mut Transaction,
                &self.Session,
                &Request,
                Notes.Judgment,
                Stale,
            )
            .await?;
            let State = Raised.State();
            sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,AgentId,ExecutionId,Epoch,CallId,Body,State,Decider,Hook) VALUES('Agent',?,?,?,?,?,?,?,?,?,?)")
                .bind(&Key).bind(&self.Session).bind(&self.Agent).bind(&self.Execution).bind(self.Epoch as i64).bind(&Call.Id).bind(Encode(&Body)?).bind(State).bind(Raised.Decider.as_ref().map(Encode).transpose()?).bind(Hook.map(Encode).transpose()?).execute(&mut **Transaction).await.map_err(Database)?;
            sqlx::query("UPDATE AgentActivities SET SideEffect=?,Preview=?,ApprovalId=?,Attempt=?,State='Running' WHERE AgentId=? AND ExecutionId=? AND Kind='Tool' AND Id=? AND Dispatched=0 AND Result IS NULL")
                .bind(Wire(Effect)?).bind(Preview.map(Encode).transpose()?).bind(&Key).bind(self.Epoch as i64).bind(&self.Agent).bind(&self.Execution).bind(&Call.Id).execute(&mut **Transaction).await.map_err(Database)?;
            let (Decider, Judgment) = Raised.Shown();
            let Value = AgentApprovalView {
                Id: Key.clone(),
                SessionId: self.Session.clone(),
                AgentId: self.Agent.clone(),
                ExecutionId: self.Execution.clone(),
                Epoch: self.Epoch,
                Call: Call.clone(),
                Status: State.into(),
                Preview: Preview.cloned(),
                Decider,
                Judgment,
                Hook: Hook.cloned(),
                SuggestedRules: Request.Suggestion(State),
            };
            Notice(
                &mut Transaction,
                &self.Session,
                "Approval.Requested",
                json!(Value),
            )
            .await?;
            self.ActivityNotice(&mut Transaction, "Tool", &Call.Id)
                .await?;
            Transaction.Commit().await.map_err(Database)?;
            break Key;
        };
        let mut Approvals = self.Store.Subscribe(Topic::Approvals).await?;
        loop {
            // Also checks owner epoch and deadline; paused Sessions may still approve but cannot dispatch.
            let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
            match self.Guard(&mut Transaction).await {
                Ok(_) => {}
                Err(Error) if Error.Code == "Agent.Paused" => {}
                Err(Error) => return Err(Error),
            }
            drop(Transaction);
            match self
                .Store
                .AgentApproval(&self.Session, &self.Agent, &self.Execution, &Key)
                .await?
                .Status
                .as_str()
            {
                "Approved" => return Ok(true),
                "Denied" => return Ok(false),
                "Pending" => {}
                _ => return Err(Fault::New("Approval.Expired", "Agent approval expired")),
            }
            tokio::select! { _=Cancel.cancelled()=>return Err(Fault::Cancelled()), _=self.Cancel.cancelled()=>return Err(Fault::Cancelled()), _=Approvals.Changed()=>{}, _=tokio::time::sleep(AgentWrites::GuardRecheck)=>{} }
        }
    }
}
