use super::*;

pub(crate) fn ApprovalRow(Row: &SqliteRow) -> Result<ApprovalView> {
    let (Decider, Judgment) = crate::ApprovalModes::RowDecision(Row)?;
    let Body: Value = Decode(Row.get("Body"))?;
    let (Call, Status) = (Decode(Row.get("Body"))?, Row.get::<String, _>("State"));
    let (Preview, Hook) = (StoredPreview(&Body)?, crate::Hooks::RowNotice(Row)?);
    let Request = crate::PermissionRules::Request {
        Call: &Call,
        Preview: Preview.as_ref(),
        Hook: Hook.as_ref(),
    };
    Ok(ApprovalView {
        SuggestedRules: Request.Suggestion(&Status),
        Id: Row.get("Id"),
        SessionId: Row.get("SessionId"),
        RunId: Row.get("RunId"),
        Call,
        Status,
        Preview,
        Workflow: Some(WorkflowApprovalScope {
            JobId: Row.get("JobId"),
            StepPath: Row.get("StepPath"),
            Attempt: Row.get::<i64, _>("Attempt") as u64,
        }),
        Decider,
        Judgment,
        Hook,
    })
}

pub(crate) async fn WakeApproval(
    Transaction: &mut Transaction<'_, Sqlite>,
    Row: &SqliteRow,
) -> Result<()> {
    sqlx::query("UPDATE WorkflowWaits SET State='Ready' WHERE JobId=? AND StepPath=? AND Kind='Approval' AND State='Waiting'")
            .bind(Row.get::<&str,_>("JobId")).bind(Row.get::<&str,_>("StepPath")).execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}
impl Store {
    pub(super) async fn WorkflowApproval(&self, Id: &str) -> Result<ApprovalView> {
        let Row = sqlx::query("SELECT * FROM WorkflowApprovals WHERE Id=?")
            .bind(Id)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)?;
        ApprovalRow(&Row)
    }
    pub(crate) async fn DecideWorkflowApproval(
        &self,
        Id: &str,
        Decision: &str,
        PreviewDigest: Option<&str>,
        Grant: Option<&RuleGrant<'_>>,
    ) -> Result<ApprovalView> {
        if !["Approve", "Deny"].contains(&Decision) {
            return Err(Fault::New("Approval.Decision", "Expected approve or deny"));
        }
        let Status = if Decision == "Approve" {
            "Approved"
        } else {
            "Denied"
        };
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row=sqlx::query("SELECT a.* FROM WorkflowApprovals a JOIN Jobs j ON j.Id=a.JobId JOIN WorkflowSteps w ON w.JobId=a.JobId AND w.StepPath=a.StepPath JOIN Sessions s ON s.Id=a.SessionId WHERE a.Id=? AND a.State='Pending' AND a.Consumed=0 AND j.SessionId=a.SessionId AND j.RunId=a.RunId AND j.State IN ('Queued','Running','Waiting') AND j.CancelRequested=0 AND w.Attempt=a.Attempt AND w.State IN ('Running','Waiting') AND s.State IN ('Active','Paused','Pausing') AND EXISTS(SELECT 1 FROM WorkflowWaits t WHERE t.JobId=a.JobId AND t.StepPath=a.StepPath AND t.Kind='Approval' AND json_extract(t.Config,'$.ApprovalId')=a.Id AND t.State='Waiting' AND ? BETWEEN t.CreatedMs AND t.DeadlineMs-1)").bind(Id).bind(crate::Waits::NowMs()?).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(||Fault::New("Approval.Expired","Approval no longer belongs to a live workflow attempt"))?;
        let mut View = ApprovalRow(&Row)?;
        if Decision == "Approve"
            && View
                .Preview
                .as_ref()
                .is_some_and(|Preview| Some(Preview.Digest()) != PreviewDigest)
        {
            return Err(Fault::New(
                "Approval.PreviewMismatch",
                "Approval must acknowledge the displayed preview digest",
            ));
        }
        View.Decider = crate::ApprovalModes::ManualDecider()?;
        sqlx::query(
            "UPDATE ExecutionApprovals SET Decider=?,State=? WHERE OwnerKind='Workflow' AND Id=?",
        )
        .bind(View.Decider.as_ref().map(Encode).transpose()?)
        .bind(Status)
        .bind(Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        WakeApproval(&mut Transaction, &Row).await?;
        View.Status = Status.into();
        let Suggestion = View.SuggestedRules.take();
        EventTransaction(
            &mut Transaction,
            &View.SessionId,
            None,
            Some(&View.Call.Id),
            "Approval.Decided",
            json!(View),
        )
        .await?;
        if let Some(Grant) = Grant.filter(|_| Decision == "Approve") {
            crate::PermissionRules::GrantTransaction(
                &mut Transaction,
                &View.SessionId,
                Suggestion,
                Grant,
            )
            .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(View)
    }
}

pub(crate) async fn ExpireApprovals(
    Transaction: &mut Transaction<'_, Sqlite>,
    Job: Option<&str>,
    Path: Option<&str>,
) -> Result<()> {
    let Rows=sqlx::query("SELECT * FROM WorkflowApprovals WHERE Consumed=0 AND State IN ('Pending','Approved') AND (? IS NULL OR JobId=?) AND (? IS NULL OR StepPath=?) AND (? IS NOT NULL OR NOT EXISTS(SELECT 1 FROM Jobs j JOIN WorkflowSteps w ON w.JobId=j.Id JOIN WorkflowWaits t ON t.JobId=j.Id AND t.StepPath=w.StepPath WHERE j.Id=WorkflowApprovals.JobId AND w.StepPath=WorkflowApprovals.StepPath AND w.Attempt=WorkflowApprovals.Attempt AND j.State IN ('Waiting','Queued') AND j.CancelRequested=0 AND w.State='Waiting' AND t.Kind='Approval' AND t.State IN ('Waiting','Ready') AND json_extract(t.Config,'$.ApprovalId')=WorkflowApprovals.Id))").bind(Job).bind(Job).bind(Path).bind(Path).bind(Job).fetch_all(&mut **Transaction).await.map_err(Database)?;
    for Row in Rows {
        let mut View = ApprovalRow(&Row)?;
        sqlx::query(
            "UPDATE ExecutionApprovals SET State='Expired' WHERE OwnerKind='Workflow' AND Id=?",
        )
        .bind(&View.Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        View.Status = "Expired".into();
        View.SuggestedRules = None;
        EventTransaction(
            Transaction,
            &View.SessionId,
            None,
            Some(&View.Call.Id),
            "Approval.Decided",
            json!(View),
        )
        .await?;
    }
    Ok(())
}

impl StepJournal {
    pub(super) async fn RequestApproval(
        &self,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Attributes: &ToolAttributes,
        Hook: Option<&HookNotice>,
        Cancel: &CancellationToken,
    ) -> Result<bool> {
        let Body = PreparedBody(Call, Preview)?;
        ArmillaryServerPorts::Workflow::Bounded(&Body)?;
        let Effect = self
            .Context
            .Session
            .Snapshot
            .ToolDefinitions
            .iter()
            .find(|Definition| Definition.Name == Call.Name)
            .ok_or_else(|| Fault::New("Workflow.Tool", "Tool is not pinned"))?
            .SideEffect
            .clone();
        if Effect != SideEffect::None && Preview.is_none() {
            return Err(Fault::New(
                "Workflow.Preview",
                "Effect tool requires a preview",
            ));
        }
        loop {
            if Cancel.is_cancelled() {
                return Err(Fault::Cancelled());
            }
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
            self.EnsureCall(&mut Transaction, Call, Attributes.Capture)
                .await?;
            let Prior=sqlx::query("SELECT * FROM WorkflowApprovals WHERE JobId=? AND StepPath=? AND CallId=? AND Attempt=? AND State!='Expired'")
                .bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(&Call.Id).bind(self.Context.Attempt as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?;
            let mut ReplacedDeadline: Option<i64> = None;
            let mut Stale = false;
            if let Some(Row) = Prior {
                let OldKey = Row.get::<&str, _>("Id");
                if Row.get::<&str, _>("State") != "Denied"
                    && (Row.get::<String, _>("Body") != Encode(&Body)?
                        || crate::Hooks::RowNotice(&Row)?.as_ref() != Hook)
                {
                    if Row.get::<bool, _>("Consumed") {
                        return Err(Fault::New("Approval.Expired", "Approval already consumed"));
                    }
                    Stale = true;
                    sqlx::query("UPDATE ExecutionApprovals SET State='Expired' WHERE Id=?")
                        .bind(OldKey)
                        .execute(&mut **Transaction)
                        .await
                        .map_err(Database)?;
                    ReplacedDeadline=sqlx::query_scalar("UPDATE WorkflowWaits SET State='Expired' WHERE JobId=? AND StepPath=? AND Kind='Approval' AND json_extract(Config,'$.ApprovalId')=? RETURNING DeadlineMs")
                        .bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(OldKey).fetch_optional(&mut **Transaction).await.map_err(Database)?;
                } else {
                    match Row.get::<&str, _>("State") {
                        "Approved" | "Denied" => {
                            let Approved = Row.get::<&str, _>("State") == "Approved";
                            sqlx::query("UPDATE WorkflowWaits SET State='Completed' WHERE JobId=? AND StepPath=? AND Kind='Approval' AND State='Ready' AND json_extract(Config,'$.ApprovalId')=?")
                            .bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(Row.get::<&str,_>("Id")).execute(&mut **Transaction).await.map_err(Database)?;
                            Transaction.Commit().await.map_err(Database)?;
                            return Ok(Approved);
                        }
                        "Pending" => {
                            return Err(Fault::New(
                                "Workflow.Waiting",
                                "Workflow is awaiting approval",
                            ));
                        }
                        _ => return Err(Fault::New("Approval.Expired", "This approval is closed")),
                    }
                }
            }
            let Key = Id();
            let Request = crate::PermissionRules::Request {
                Call,
                Preview,
                Hook,
            };
            let Decider = if Stale {
                None
            } else {
                crate::ApprovalModes::AutomaticDecider(
                    &mut Transaction,
                    &self.Context.Session.SessionId,
                    &Request,
                )
                .await?
            };
            let State = if Decider.is_some() {
                "Approved"
            } else {
                "Pending"
            };
            sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,JobId,StepPath,Attempt,CallId,Body,State,Decider,Hook) VALUES('Workflow',?,?,?,?,?,?,?,?,?,?,?)").bind(&Key).bind(&self.Context.Session.SessionId).bind(&self.Context.Session.RunId).bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(self.Context.Attempt as i64).bind(&Call.Id).bind(Encode(&Body)?).bind(State).bind(Decider.as_ref().map(Encode).transpose()?).bind(Hook.map(Encode).transpose()?).execute(&mut **Transaction).await.map_err(Database)?;
            sqlx::query("UPDATE WorkflowActivities SET SideEffect=?,Preview=?,ApprovalId=?,Attempt=?,State='Running' WHERE JobId=? AND StepPath=? AND Kind='Tool' AND Id=? AND Dispatched=0 AND Result IS NULL").bind(Wire(&Effect)?).bind(Preview.map(Encode).transpose()?).bind(&Key).bind(self.Context.Attempt as i64).bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(&Call.Id).execute(&mut **Transaction).await.map_err(Database)?;
            if State == "Pending" {
                let Now = crate::Waits::NowMs()?;
                let Remaining = self
                    .Context
                    .Deadline
                    .saturating_duration_since(tokio::time::Instant::now());
                let Deadline =
                    Now.saturating_add(i64::try_from(Remaining.as_millis()).map_err(Database)?);
                let Deadline = ReplacedDeadline.map_or(Deadline, |Old| Old.min(Deadline));
                if Deadline <= Now {
                    return Err(Fault::New(
                        "Budget.Timeout",
                        "Original approval deadline expired",
                    ));
                }
                let Inserted = sqlx::query("INSERT INTO WorkflowWaits(JobId,StepPath,Kind,State,Config,Input,CreatedMs,DeadlineMs) VALUES(?,?,'Approval','Waiting',?,'null',?,?) ON CONFLICT(JobId,StepPath) DO UPDATE SET Kind='Approval',State='Waiting',Config=excluded.Config,Input='null',CreatedMs=excluded.CreatedMs,DeadlineMs=excluded.DeadlineMs,WakeMs=NULL,Signal=NULL,IdempotencyKey=NULL,Payload=NULL WHERE WorkflowWaits.State IN ('Completed','Expired','Cancelled')")
                .bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(Encode(&json!({"ApprovalId":Key}))?).bind(Now).bind(Deadline).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
                if Inserted != 1 {
                    return Err(Fault::New(
                        "Approval.Pending",
                        "Step already has a durable wait",
                    ));
                }
            }
            let View = ApprovalView {
                Id: Key.clone(),
                SessionId: self.Context.Session.SessionId.clone(),
                RunId: self.Context.Session.RunId.clone(),
                Call: Call.clone(),
                Status: State.into(),
                Preview: Preview.cloned(),
                Workflow: Some(WorkflowApprovalScope {
                    JobId: self.Context.WorkflowId.clone(),
                    StepPath: self.Context.StepPath.clone(),
                    Attempt: self.Context.Attempt,
                }),
                Decider,
                Judgment: None,
                Hook: Hook.cloned(),
                SuggestedRules: Request.Suggestion(State),
            };
            EventTransaction(
                &mut Transaction,
                &View.SessionId,
                None,
                Some(&Call.Id),
                "Approval.Requested",
                json!(View),
            )
            .await?;
            self.Notice(&mut Transaction, "Tool", &Call.Id).await?;
            Transaction.Commit().await.map_err(Database)?;
            if State == "Approved" {
                return Ok(true);
            }
            return Err(Fault::New(
                "Workflow.Waiting",
                "Workflow is awaiting approval",
            ));
        }
    }
}
