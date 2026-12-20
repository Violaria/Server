//! Run admission, approval decisions, effect reconciliation and startup recovery.
use super::*;
use ArmillaryServerPorts::RunJournal as _;

#[derive(Default)]
pub struct RunAdmission<'a> {
    pub Actor: Option<&'a ExecutionActor>,
    pub Caller: Option<&'a ArmillaryServerPorts::Principals::Caller>,
    pub Inputs: Option<&'a [SessionInput]>,
    pub Trial: Option<SessionSnapshot>,
    pub Refreshed: Option<(&'a SessionSnapshot, Option<&'a VersionRef>)>,
}

/// Only calls previously dispatched to a folder are eligible for device recovery.
pub struct FolderAttempt {
    pub SessionId: String,
    pub RunId: String,
    pub Call: ToolCall,
}

fn FolderEffect(Call: &ToolCall, Preview: &ToolPreview, Workspace: &str) -> bool {
    match (Call.Name.as_str(), Preview) {
        ("Write" | "Edit" | "NotebookEdit", ToolPreview::FileChange(_)) => true,
        ("ApplyPatch", ToolPreview::Patch(_)) => true,
        ("Exec", ToolPreview::Command(Details)) => Details.Command.WorkspaceId == Workspace,
        _ => false,
    }
}

impl Store {
    pub async fn UnresolvedFolderCalls(&self, Device: &str) -> Result<Vec<FolderAttempt>> {
        let Rows = sqlx::query(
            "SELECT r.SessionId,r.Id,s.WorkspaceId,c.Intent FROM Folders f
             JOIN Sessions s ON s.WorkspaceId=f.Id JOIN Runs r ON r.SessionId=s.Id
             JOIN Calls c ON c.RunId=r.Id AND c.DispatchRunId=r.Id
             WHERE f.DeviceId=? AND r.State='ReconcileRequired'
             AND c.Result IS NULL AND c.Effect='Reconcile' ORDER BY r.Id,c.CallId",
        )
        .bind(Device)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let mut Attempts = Vec::new();
        for Row in Rows {
            let Intent: &str = Row.get("Intent");
            let Some(Preview) = StoredPreview(&Decode(Intent)?)? else {
                continue;
            };
            let Call = Decode(Intent)?;
            if FolderEffect(&Call, &Preview, Row.get("WorkspaceId")) {
                Attempts.push(FolderAttempt {
                    SessionId: Row.get("SessionId"),
                    RunId: Row.get("Id"),
                    Call,
                });
            }
        }
        Ok(Attempts)
    }
    /// Query a previously accepted request before consulting mutable dependencies.
    pub async fn LookupRun(
        &self,
        Session: &str,
        Key: &str,
        Request: &RunRequest,
    ) -> Result<Option<RunView>> {
        crate::RequireIdempotencyKey(Key)?;
        let Hash = Digest(Encode(Request)?.as_bytes());
        let Row = sqlx::query(concat!(
            "SELECT ",
            RunColumns!(),
            ",RequestHash FROM Runs WHERE SessionId=? AND IdemKey=?"
        ))
        .bind(Session)
        .bind(Key)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?;
        Row.map(|Row| {
            if Row.get::<String, _>("RequestHash") != Hash {
                return Err(Fault::New(
                    "Idempotency.Conflict",
                    "Idempotency key was used with a different request",
                ));
            }
            RunRow(&Row)
        })
        .transpose()
    }
    pub async fn AcceptRun(
        &self,
        Session: &str,
        Key: &str,
        Request: &RunRequest,
    ) -> Result<(RunView, bool)> {
        self.AcceptRunSelected(Session, Key, Request, RunAdmission::default())
            .await
    }
    pub async fn AcceptRunSelected(
        &self,
        Session: &str,
        Key: &str,
        Request: &RunRequest,
        Admission: RunAdmission<'_>,
    ) -> Result<(RunView, bool)> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let (Run, Accepted) =
            AcceptRunIn(&mut Transaction, Session, Key, Request, Admission).await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok((self.Run(&Run).await?, Accepted))
    }
    /// Creates a Session whose lifetime is its first Run and accepts that Run
    /// in the same transaction. Repeating the call with the same Session key
    /// and request returns the original Run.
    pub async fn AcceptRunSession(
        &self,
        New: NewSession<'_>,
        Caller: &ArmillaryServerPorts::Principals::Caller,
        Key: &str,
        Request: &RunRequest,
    ) -> Result<(RunView, bool)> {
        let NewSession {
            Id: Session,
            Workspace,
            Snapshot,
            Terms,
        } = New;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions WHERE Id=?)")
            .bind(Session)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if !Exists {
            crate::Sessions::InsertSession(
                &mut Transaction,
                Session,
                Workspace,
                Snapshot,
                Terms,
                None,
            )
            .await?;
        }
        let (Run, Accepted) = AcceptRunIn(
            &mut Transaction,
            Session,
            Key,
            Request,
            RunAdmission {
                Actor: Some(&Caller.Actor()),
                Caller: Some(Caller),
                ..RunAdmission::default()
            },
        )
        .await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok((self.Run(&Run).await?, Accepted))
    }
}

/// A Session that `AcceptRunSession` creates together with its first Run.
pub struct NewSession<'a> {
    pub Id: &'a str,
    pub Workspace: &'a str,
    pub Snapshot: &'a SessionSnapshot,
    pub Terms: &'a crate::SessionTerms,
}

/// Install the validated head only while it still belongs to this admission.
async fn RefreshSession(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Snapshot: &SessionSnapshot,
    Model: Option<&VersionRef>,
) -> Result<()> {
    let Current: Option<i64> = sqlx::query_scalar("SELECT MAX(c.Revision) FROM Configs c JOIN RecipeMembers m ON m.Id=c.Id AND m.Active=1 WHERE c.Kind='Recipes' AND c.Id=?")
                .bind(&Snapshot.Recipe.Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Current != Some(Snapshot.Recipe.Revision as i64) {
        return Err(Fault::New(
            "Config.RevisionConflict",
            "Recipe changed during admission",
        ));
    }
    sqlx::query("UPDATE Sessions SET Snapshot=?,Model=? WHERE Id=?")
        .bind(Encode(Snapshot)?)
        .bind(Model.map(Encode).transpose()?)
        .bind(Session)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}

/// Accepts a Run inside the caller's write transaction. Returns the Run ID
/// and whether this call accepted it; a repeated key with the same request
/// returns the Run it accepted before.
async fn AcceptRunIn(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Key: &str,
    Request: &RunRequest,
    Admission: RunAdmission<'_>,
) -> Result<(String, bool)> {
    {
        let RunAdmission {
            Actor,
            Caller,
            Inputs,
            Trial,
            Refreshed,
        } = Admission;
        crate::RequireIdempotencyKey(Key)?;
        ArmillaryProtocol::ValidateDocument("RunRequest", &json!(Request))
            .map_err(|Error| Fault::New("Run.Request", Error))?;
        let Body = Encode(Request)?;
        let Hash = Digest(Body.as_bytes());
        if let Some(Row) = sqlx::query(concat!(
            "SELECT ",
            RunColumns!(),
            ",RequestHash FROM Runs WHERE SessionId=? AND IdemKey=?"
        ))
        .bind(Session)
        .bind(Key)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        {
            if Row.get::<String, _>("RequestHash") != Hash {
                return Err(Fault::New(
                    "Idempotency.Conflict",
                    "Idempotency key was used with a different request",
                ));
            }
            return Ok((Row.get("Id"), false));
        }
        if let Some((Snapshot, Model)) = Refreshed {
            RefreshSession(Transaction, Session, Snapshot, Model).await?;
        }
        let Row = sqlx::query("SELECT State,Snapshot FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        if Row.get::<String, _>("State") != "Active" {
            return Err(Fault::New("Session.NotActive", "Session is not active"));
        }
        Admissible(Transaction, Session, Request, Inputs.is_some()).await?;
        let Run = Id();
        let Settings =
            crate::StoredSessionSettings::SettingsTransaction(Transaction, Session).await?;
        let Access = match Caller {
            Some(ArmillaryServerPorts::Principals::Caller::Principal { Access, .. }) => {
                Some(Encode(Access)?)
            }
            _ => None,
        };
        sqlx::query("INSERT INTO Runs(Id,SessionId,State,Request,Settings,Snapshot,IdemKey,RequestHash,Actor,Authority,AdmittedAccess) VALUES(?,?,'Queued',?,?,?,?,?,?,?,?)")
            .bind(&Run).bind(Session).bind(Body).bind(Encode(&Settings)?).bind(Row.get::<String,_>("Snapshot")).bind(Key).bind(Hash).bind(Actor.map(Encode).transpose()?).bind(Caller.map(|C| Encode(&C.Actor())).transpose()?).bind(Access).execute(&mut **Transaction).await.map_err(Database)?;
        let mut Snapshot = match (
            Request.Workflow.as_ref().and_then(|W| W.Candidate.as_ref()),
            Trial,
        ) {
            (None, None) => Decode(Row.get("Snapshot"))?,
            (Some(_), Some(Frozen)) => Frozen,
            _ => {
                return Err(Fault::New(
                    "Workflow.TrialContext",
                    "A trial requires a checked Session context",
                ));
            }
        };
        if sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM SandboxSessions WHERE SessionId=?)",
        )
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?
        {
            let Live = crate::RunEffects::RunCaller(Transaction, &Run).await?;
            if Caller.is_none_or(|C| C.Owner() != Live.Owner()) {
                return Err(Fault::New(
                    "Sandbox.NotGranted",
                    "Sandbox Run requires an authenticated caller",
                ));
            }
        }
        if let Some(Sources) = &mut Snapshot.Settings {
            ArmillaryServerPorts::Layers::RecordSession(Sources, Session, &Settings);
        }
        MemoryFederation::AttachContributions(
            Transaction,
            Session,
            Key,
            &Run,
            Request,
            &mut Snapshot,
        )
        .await?;
        sqlx::query("UPDATE Runs SET Snapshot=? WHERE Id=?")
            .bind(Encode(&Snapshot)?)
            .bind(&Run)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Budgets::AdmitRun(
            Transaction,
            Session,
            &Run,
            &Snapshot.Recipe.Budget,
            Request.AttemptOf.as_deref(),
        )
        .await?;
        EventTransaction(
            Transaction,
            Session,
            Some(&Run),
            None,
            "Run.Accepted",
            json!({"RunId":Run,"State":"Queued","AttemptOf":Request.AttemptOf,"Actor":Actor}),
        )
        .await?;
        // Notices of Jobs whose owner has ended come before the new input.
        if Request.Workflow.is_none() && Request.Compaction.is_none() {
            crate::JobNotices::Deliver(
                Transaction,
                Session,
                crate::JobNotices::Recipient::Run(&Run),
                0,
            )
            .await?;
        }
        if let Some(Items) = Inputs {
            for Item in Items {
                Inputs::ConsumeInputTransaction(Transaction, Session, &Run, Item).await?;
            }
        } else if Request.Compaction.is_none() {
            let mut Message = TextMessage("User", &Request.Input);
            Message.Blocks.extend(
                crate::Artifacts::AttachmentBlocks(
                    Transaction,
                    Session,
                    Request.Attachments.as_ref(),
                )
                .await?,
            );
            let Snapshot: SessionSnapshot = Decode(Row.get("Snapshot"))?;
            Message.Skill = ArmillaryServerPorts::Skills::Selected(
                &Snapshot,
                &Request.Input,
                Request.Skill.as_ref(),
                Session,
                false,
            )?;
            MessageTransaction(Transaction, Session, &Run, &Message).await?;
        }
        Ok((Run, true))
    }
}

/// Checks that the Session can take a new Run: nothing is active or
/// unreconciled, consumed inputs have settled, and a retry names a Run that
/// ended without completing.
async fn Admissible(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Request: &RunRequest,
    Consuming: bool,
) -> Result<()> {
    let Active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM Runs WHERE SessionId=? AND State IN ('Queued','Running','AwaitingPermission','ReconcileRequired')")
        .bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Active != 0 {
        return Err(Fault::New(
            "Run.Active",
            "Session already has an active or unreconciled Run",
        ));
    }
    let Unresolved: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM Jobs WHERE SessionId=? AND State='ReconcileRequired'",
    )
    .bind(Session)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if Unresolved > 0 {
        return Err(Fault::New(
            "Job.ReconcileRequired",
            "Session has unreconciled jobs",
        ));
    }
    if Consuming {
        let Settling:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Runs r ON r.Id=j.RunId WHERE j.SessionId=? AND r.State!='Completed' AND j.State IN ('Queued','Running','Waiting'))")
            .bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Settling {
            return Err(Fault::New(
                "Input.Settling",
                "Cancelled Run jobs are still settling",
            ));
        }
    }
    if let Some(Parent) = &Request.AttemptOf {
        let Prior: Option<String> =
            sqlx::query_scalar("SELECT Request FROM Runs WHERE Id=? AND SessionId=?")
                .bind(Parent)
                .bind(Session)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if let Some(Prior) = Prior {
            let Prior: RunRequest = Decode(&Prior)?;
            if Prior.Workflow != Request.Workflow
                || Prior.Skill != Request.Skill
                || Prior.Compaction != Request.Compaction
            {
                return Err(Fault::New(
                    "Workflow.AttemptSelector",
                    "A retry must preserve its original workflow, skill or compaction selector",
                ));
            }
        }
        let State: Option<String> =
            sqlx::query_scalar("SELECT State FROM Runs WHERE Id=? AND SessionId=?")
                .bind(Parent)
                .bind(Session)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if !matches!(
            State.as_deref(),
            Some("Interrupted" | "Failed" | "Cancelled")
        ) {
            return Err(Fault::New(
                "Run.InvalidAttempt",
                "Attempt must reference an interrupted, failed or cancelled Run in this Session",
            ));
        }
    }
    let Latest =
        sqlx::query("SELECT Id,State FROM Runs WHERE SessionId=? ORDER BY rowid DESC LIMIT 1")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    if let Some(Latest) = Latest
        && Latest.get::<String, _>("State") == "Interrupted"
        && Request.AttemptOf.as_deref() != Some(Latest.get::<&str, _>("Id"))
    {
        return Err(Fault::New(
            "Run.AttemptRequired",
            "Continuing an interrupted Run requires an explicit AttemptOf reference",
        )
        .Param("RunId", Latest.get::<String, _>("Id")));
    }
    Ok(())
}

impl Store {
    pub async fn Run(&self, Key: &str) -> Result<RunView> {
        let Row = sqlx::query(concat!("SELECT ", RunColumns!(), " FROM Runs WHERE Id=?"))
            .bind(Key)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Run.NotFound", "Run does not exist"))?;
        RunRow(&Row)
    }
    pub async fn RunSnapshot(&self, Key: &str) -> Result<SessionSnapshot> {
        let Body: Option<String> = sqlx::query_scalar("SELECT Snapshot FROM Runs WHERE Id=?")
            .bind(Key)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?;
        Decode(&Body.ok_or_else(|| Fault::New("Run.NotFound", "Run does not exist"))?)
    }
    /// The Session's latest context reading when `run` is its latest Run and no compaction
    /// was committed after the reading: what idle compaction decides on.
    pub async fn IdleCompactionReading(
        &self,
        Session: &str,
        Run: &str,
    ) -> Result<Option<ArmillaryProtocol::ContextMeasurement>> {
        let Latest: Option<String> =
            sqlx::query_scalar("SELECT Id FROM Runs WHERE SessionId=? ORDER BY rowid DESC LIMIT 1")
                .bind(Session)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        if Latest.as_deref() != Some(Run) {
            return Ok(None);
        }
        let Reading: Option<String> = sqlx::query_scalar(
            "SELECT measured.Payload FROM Events measured
             WHERE measured.SessionId=?1 AND measured.Kind='Extension.Context.Measured'
               AND NOT EXISTS (SELECT 1 FROM Events committed WHERE committed.SessionId=?1
                 AND committed.Kind='Extension.Compaction.Committed'
                 AND committed.Sequence>measured.Sequence)
             ORDER BY measured.Sequence DESC LIMIT 1",
        )
        .bind(Session)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?;
        Reading.as_deref().map(Decode).transpose()
    }
    /// The Session's queued or running idle compaction that has not reserved a sampling yet:
    /// a new input cancels it instead of waiting for it.
    pub async fn UnsampledIdleCompaction(&self, Session: &str) -> Result<Option<String>> {
        sqlx::query_scalar(
            "SELECT r.Id FROM Runs r WHERE r.SessionId=? AND r.State IN ('Queued','Running')
               AND json_extract(r.Request,'$.Compaction.Origin')='Idle'
               AND NOT EXISTS (SELECT 1 FROM BudgetSamples s WHERE s.Owner='run:'||r.Id)
             LIMIT 1",
        )
        .bind(Session)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)
    }
    /// Freezes the compaction window settings into a Run that has not started.
    pub async fn SetRunCompactionWindow(
        &self,
        Key: &str,
        Layers: &ArmillaryProtocol::CompactionWindowLayers,
    ) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Snapshot FROM Runs WHERE Id=? AND State='Queued'")
                .bind(Key)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Some(Body) = Body else {
            return Ok(());
        };
        let mut Snapshot: SessionSnapshot = Decode(&Body)?;
        Snapshot.CompactionWindow = Some(Layers.clone());
        sqlx::query("UPDATE Runs SET Snapshot=? WHERE Id=?")
            .bind(Encode(&Snapshot)?)
            .bind(Key)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn DecideApproval(&self, Key: &str, Decision: &str) -> Result<ApprovalView> {
        self.DecidePreparedApproval(Key, Decision, None).await
    }
    pub async fn DecidePreparedApproval(
        &self,
        Key: &str,
        Decision: &str,
        PreviewDigest: Option<&str>,
    ) -> Result<ApprovalView> {
        self.DecideGrantingApproval(Key, Decision, PreviewDigest, None, None)
            .await
    }
    /// Decides a request; an approval with a grant also stores the rules the
    /// request suggested.
    pub async fn DecideGrantingApproval(
        &self,
        Key: &str,
        Decision: &str,
        PreviewDigest: Option<&str>,
        Grant: Option<&RuleGrant<'_>>,
        Answers: Option<&Vec<String>>,
    ) -> Result<ApprovalView> {
        if sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM WorkflowApprovals WHERE Id=?)",
        )
        .bind(Key)
        .fetch_one(&self.Pool)
        .await
        .map_err(Database)?
        {
            return self
                .DecideWorkflowApproval(Key, Decision, PreviewDigest, Grant)
                .await;
        }
        if !["Approve", "Deny"].contains(&Decision) {
            return Err(Fault::New("Approval.Invalid", "Invalid approval decision"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query("SELECT a.Id,a.SessionId,a.RunId,a.Body,a.State,a.Decider,a.Hook,(r.State='AwaitingPermission' OR (r.State IN ('Queued','Running') AND EXISTS(SELECT 1 FROM RunApprovalTurns t WHERE t.RunId=r.Id AND t.CallId=a.CallId))) AND NOT EXISTS(SELECT 1 FROM RunCancelIntents c WHERE c.RunId=r.Id) AND NOT EXISTS(SELECT 1 FROM RunBudgetLinks l JOIN AgentBudgetAccounts b ON b.Id=l.AccountId WHERE l.RunId=r.Id AND julianday(b.DeadlineAt)<=julianday('now')) AS CanDecide FROM Approvals a JOIN Runs r ON r.Id=a.RunId WHERE a.Id=?")
            .bind(Key).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(|| Fault::New("Approval.NotFound","Approval does not exist"))?;
        let mut Approval = ApprovalRow(&Row)?;
        if Approval.Status != "Pending" || !Row.get::<bool, _>("CanDecide") {
            return Err(Fault::New(
                "Approval.Expired",
                "Approval is no longer pending",
            ));
        }
        if Decision == "Approve"
            && let Some(Preview) = &Approval.Preview
            && PreviewDigest != Some(Preview.Digest())
        {
            return Err(Fault::New(
                "Approval.PreviewMismatch",
                "Approval must acknowledge the displayed preview digest",
            ));
        }
        let Suggestion = Approval.SuggestedRules.take();
        Approval.Status = if Decision == "Approve" {
            "Approved"
        } else {
            "Denied"
        }
        .into();
        Approval.Decider = crate::ApprovalModes::ManualDecider()?;
        if let Some(Decider) = &mut Approval.Decider
            && Decision == "Approve"
            && ArmillaryServerPorts::Dialogue::Personal(&Approval.Call.Name)
        {
            Decider.Answers = Answers.cloned();
        }
        sqlx::query(
            "UPDATE ExecutionApprovals SET Decider=?,State=? WHERE OwnerKind='Run' AND Id=?",
        )
        .bind(Approval.Decider.as_ref().map(Encode).transpose()?)
        .bind(&Approval.Status)
        .bind(Key)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            &Approval.SessionId,
            Some(&Approval.RunId),
            Some(&Approval.Call.Id),
            "Approval.Decided",
            json!(Approval),
        )
        .await?;
        if let Some(Grant) = Grant.filter(|_| Decision == "Approve") {
            PermissionRules::GrantTransaction(
                &mut Transaction,
                &Approval.SessionId,
                Suggestion,
                Grant,
            )
            .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Approval)
    }
    /// Resolves every call of the Run without a result by what the operator
    /// says about their effects.
    pub async fn ResolveRun(
        &self,
        Run: &str,
        Outcome: &str,
        Note: Option<&str>,
    ) -> Result<RunView> {
        let (Code, Message) = match Outcome {
            "Applied" => (
                "Tool.EffectApplied",
                "The operator confirmed that this call took effect; its output is lost",
            ),
            "NotApplied" => (
                "Tool.EffectNotApplied",
                "The operator confirmed that this call had no effect",
            ),
            _ => (
                "Tool.EffectUnknown",
                "This call was interrupted and its outcome is unknown; check what it changed before you repeat it",
            ),
        };
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query("SELECT SessionId,State,(Actor IS NOT NULL AND json_extract(Request,'$.Workflow') IS NOT NULL) AS DirectWorkflow FROM Runs WHERE Id=?")
            .bind(Run)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Run.NotFound", "Run does not exist"))?;
        if Row.get::<&str, _>("State") != "ReconcileRequired" {
            return Err(Fault::New(
                "Run.ReconcileConflict",
                "Run does not require effect reconciliation",
            ));
        }
        let Session: String = Row.get("SessionId");
        let Intents: Vec<String> = sqlx::query_scalar(
            "SELECT Request FROM UnresolvedToolAttempts WHERE OwnerKind='Run' AND OwnerId=?",
        )
        .bind(Run)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
        for Intent in Intents {
            let Call: ToolCall = Decode(&Intent)?;
            let mut Content = json!({"Error":Fault::New(Code, Message)});
            if let Some(Note) = Note {
                Content["Note"] = json!(Note);
            }
            let Result = ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name,
                Content,
                IsError: true,
                Artifacts: vec![],
                Receipt: None,
            };
            if Outcome == "Unknown" {
                sqlx::query("UPDATE Calls SET OutcomeUnknown=1 WHERE RunId=? AND CallId=?")
                    .bind(Run)
                    .bind(&Call.Id)
                    .execute(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            }
            if Row.get::<bool, _>("DirectWorkflow")
                && Call.Id == ArmillaryServerPorts::RunPolicy::WorkflowSubmission
            {
                SaveResultTransaction(&mut Transaction, &Session, Run, &Result).await?;
            } else {
                FinishResultTransaction(&mut Transaction, &Session, Run, &Result).await?;
            }
            EventTransaction(
                &mut Transaction,
                &Session,
                Some(Run),
                Some(&Call.Id),
                "Extension.Reconciliation",
                json!({"CallId":Call.Id,"Outcome":Outcome,"Note":Note,"Source":"Operator"}),
            )
            .await?;
        }
        EndReconciliation(&mut Transaction, &Session, Run).await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Run(Run).await
    }
    pub async fn Reconcile(&self, Run: &str, Result: &ToolResult, Note: &str) -> Result<RunView> {
        self.ReconcileFrom(Run, Result, Note, None).await
    }
    pub async fn ReconcileDevice(
        &self,
        Device: &str,
        Run: &str,
        Result: &ToolResult,
    ) -> Result<RunView> {
        self.ReconcileFrom(Run, Result, "Recovered from device receipt", Some(Device))
            .await
    }
    async fn ReconcileFrom(
        &self,
        Run: &str,
        Result: &ToolResult,
        Note: &str,
        Device: Option<&str>,
    ) -> Result<RunView> {
        if Note.trim().is_empty() || Note.len() > 4096 {
            return Err(Fault::New(
                "Run.ReconcileNote",
                "A bounded investigation note is required",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query(concat!("SELECT ", RunColumns!(), " FROM Runs WHERE Id=?"))
            .bind(Run)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Run.NotFound", "Run does not exist"))?;
        let View = RunRow(&Row)?;
        if View.State != RunState::ReconcileRequired {
            return Err(Fault::New(
                "Run.ReconcileConflict",
                "Run does not require effect reconciliation",
            ));
        }
        let Intent:Option<String>=sqlx::query_scalar("SELECT Request FROM UnresolvedToolAttempts WHERE OwnerKind='Run' AND OwnerId=? AND CallId=?").bind(Run).bind(&Result.CallId).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        let Intent = Intent.ok_or_else(|| {
            Fault::New(
                "Run.ReconcileConflict",
                "Call has no unresolved external effect",
            )
        })?;
        let Call: ToolCall = Decode(&Intent)?;
        let Source = if let Some(Device) = Device {
            // An operator may have reconciled the call while the device was offline.
            // Revalidate ownership and the original preview under the same write lock.
            let Workspace: Option<String> = sqlx::query_scalar(
                "SELECT f.Id FROM Folders f JOIN Sessions s ON s.WorkspaceId=f.Id
                 JOIN Runs r ON r.SessionId=s.Id JOIN Calls c ON c.RunId=r.Id
                 WHERE f.DeviceId=? AND r.Id=? AND c.DispatchRunId=r.Id AND c.CallId=?",
            )
            .bind(Device)
            .bind(Run)
            .bind(&Call.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
            let Preview = StoredPreview(&Decode(&Intent)?)?
                .filter(|Preview| {
                    Workspace
                        .as_ref()
                        .is_some_and(|Id| FolderEffect(&Call, Preview, Id))
                })
                .ok_or_else(|| {
                    Fault::New(
                        "Run.ReconcileConflict",
                        "Call does not belong to this device",
                    )
                })?;
            ArmillaryServerPorts::ValidateResult(&Call, Some(&Preview), Result.clone())?;
            "DeviceReceipt"
        } else {
            "Operator"
        };
        if Result.Name != Call.Name {
            return Err(Fault::New(
                "Run.ReconcileConflict",
                "Result does not match the recorded tool",
            ));
        }
        for Artifact in &Result.Artifacts {
            self.StoredArtifact(&mut **Transaction, &View.SessionId, &Artifact.Id)
                .await?;
        }
        if View.Workflow.is_some()
            && View.Actor.is_some()
            && Result.CallId == ArmillaryServerPorts::RunPolicy::WorkflowSubmission
        {
            SaveResultTransaction(&mut Transaction, &View.SessionId, Run, Result).await?;
        } else {
            FinishResultTransaction(&mut Transaction, &View.SessionId, Run, Result).await?;
        }
        EventTransaction(
            &mut Transaction,
            &View.SessionId,
            Some(Run),
            Some(&Call.Id),
            "Extension.Reconciliation",
            json!({"CallId":Call.Id,"Note":Note,"Source":Source}),
        )
        .await?;
        let Remaining: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM UnresolvedToolAttempts WHERE OwnerKind='Run' AND OwnerId=?",
        )
        .bind(Run)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Remaining == 0 {
            EndReconciliation(&mut Transaction, &View.SessionId, Run).await?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Run(Run).await
    }
    pub async fn Recover(&self) -> Result<Vec<RunView>> {
        ResearchLedger::Recover(self)
            .await
            .map_err(|Error| Error.Param("RecoveryPhase", "Research"))?;
        GatewayAccounting::Recovery::Recover(self, MemoryFederation::NowMs())
            .await
            .map_err(|Error| Error.Param("RecoveryPhase", "Gateway"))?;
        self.RecoverMemoryContributions()
            .await
            .map_err(|Error| Error.Param("RecoveryPhase", "MemoryContributions"))?;
        self.RecoverWorkflowSteps()
            .await
            .map_err(|Error| Error.Param("RecoveryPhase", "WorkflowSteps"))?;
        self.RecoverJobs()
            .await
            .map_err(|Error| Error.Param("RecoveryPhase", "Jobs"))?;
        let Rows = sqlx::query(concat!(
            "SELECT ",
            RunColumns!(),
            " FROM Runs WHERE State IN ('Queued','Running','AwaitingPermission')"
        ))
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let mut Recovered = Vec::new();
        for Row in Rows {
            let Run = RunRow(&Row)?;
            let Unknown: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM UnresolvedToolAttempts WHERE OwnerKind='Run' AND OwnerId=?",
            )
            .bind(&Run.Id)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)?;
            let Cancelled: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=?)")
                    .bind(&Run.Id)
                    .fetch_one(&self.Pool)
                    .await
                    .map_err(Database)?;
            let State = if Unknown > 0 {
                RunState::ReconcileRequired
            } else if Cancelled {
                RunState::Cancelled
            } else {
                RunState::Interrupted
            };
            self.Journal(&Run.SessionId, &Run.Id)
                .Transition(
                    State,
                    Some(&Fault::New(
                        "Run.Interrupted",
                        "Server stopped before this Run finished",
                    )),
                )
                .await?;
            let FinalView = self.Run(&Run.Id).await?;
            if matches!(
                FinalView.State,
                RunState::Interrupted | RunState::ReconcileRequired | RunState::Cancelled
            ) {
                Recovered.push(FinalView);
            }
        }
        // A pause request at shutdown is still a pause after recovery.
        for Session in self.Sessions().await? {
            if Session.State == SessionState::Pausing {
                self.SetSessionState(&Session.Id, SessionState::Paused)
                    .await?;
            }
            if Session.State == SessionState::Closing {
                self.SetSessionState(&Session.Id, SessionState::Closed)
                    .await?;
            }
        }
        self.RecoverAgentRecords()
            .await
            .map_err(|Error| Error.Param("RecoveryPhase", "Agents"))?;
        Budgets::Recover(self)
            .await
            .map_err(|Error| Error.Param("RecoveryPhase", "Budgets"))?;
        self.RecoverInputs()
            .await
            .map_err(|Error| Error.Param("RecoveryPhase", "Inputs"))?;
        self.RecoverCrons(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(Database)?
                .as_millis() as u64,
        )
        .await?;
        Ok(Recovered)
    }
}
/// The Run's last unknown effect is resolved: the Run ends as interrupted.
async fn EndReconciliation(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
) -> Result<()> {
    RepairResultsTransaction(Transaction, Session, Run).await?;
    sqlx::query("UPDATE Runs SET State='Interrupted' WHERE Id=?")
        .bind(Run)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    EventTransaction(
        Transaction,
        Session,
        Some(Run),
        None,
        "Run.State",
        json!({"RunId":Run,"State":"Interrupted","Reason":"Reconciled"}),
    )
    .await?;
    Ok(())
}
/// The dispatched calls of a Run whose outcome is unknown.
fn UnresolvedCalls(Row: &SqliteRow) -> Result<Option<Vec<UnresolvedCall>>> {
    let Some(Intents) = Row.get::<Option<String>, _>("Unresolved") else {
        return Ok(None);
    };
    Decode::<Vec<Value>>(&Intents)?
        .iter()
        .map(|Body| {
            Ok(UnresolvedCall {
                Call: Decode(&Body.to_string())?,
                Preview: StoredPreview(Body)?,
            })
        })
        .collect::<Result<_>>()
        .map(Some)
}
pub(crate) fn RunRow(Row: &SqliteRow) -> Result<RunView> {
    let Error: Option<String> = Row.get("Error");
    let Request: RunRequest = Decode(Row.get("Request"))?;
    let Settings: Option<String> = Row.get("Settings");
    Ok(RunView {
        Settings: Settings.map(|Body| Decode(&Body)).transpose()?,
        Unresolved: UnresolvedCalls(Row)?,
        Actor: Row
            .get::<Option<&str>, _>("Actor")
            .map(Decode)
            .transpose()?,
        Controls: Request.Controls,
        Compaction: Request.Compaction,
        Skill: Request.Skill,
        Workflow: Request.Workflow,
        Id: Row.get("Id"),
        SessionId: Row.get("SessionId"),
        State: Decode(&Encode(&Row.get::<String, _>("State"))?)?,
        CreatedAt: Row.get("CreatedAt"),
        Error: Error.map(|Encoded| Decode(&Encoded)).transpose()?,
    })
}
pub(crate) fn ApprovalRow(Row: &SqliteRow) -> Result<ApprovalView> {
    let Body: Value = Decode(Row.get("Body"))?;
    let (Decider, Judgment) = crate::ApprovalModes::RowDecision(Row)?;
    let (Call, Status) = (Decode(Row.get("Body"))?, Row.get::<String, _>("State"));
    let (Preview, Hook) = (StoredPreview(&Body)?, crate::Hooks::RowNotice(Row)?);
    let Request = PermissionRules::Request {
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
        Workflow: None,
        Decider,
        Judgment,
        Hook,
    })
}

impl Store {
    /// The Session a Run, workflow or Agent approval belongs to.
    pub async fn ApprovalSession(&self, Approval: &str) -> Result<String> {
        sqlx::query_scalar("SELECT SessionId FROM ExecutionApprovals WHERE Id=?1")
            .bind(Approval)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Approval.NotFound", "Approval does not exist"))
    }
}
