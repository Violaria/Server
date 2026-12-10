//! Run admission, approval decisions, effect reconciliation and startup recovery.
use super::*;

#[derive(Default)]
pub struct RunAdmission<'a> {
    pub actor: Option<&'a ExecutionActor>,
    pub caller: Option<&'a ArmillaryCore::Principals::Caller>,
    pub inputs: Option<&'a [SessionInput]>,
    pub trial: Option<SessionSnapshot>,
    pub refreshed: Option<(&'a SessionSnapshot, Option<&'a VersionRef>)>,
}

impl Store {
    /// Query a previously accepted request before consulting mutable dependencies.
    pub async fn lookupRun(
        &self,
        session: &str,
        key: &str,
        request: &RunRequest,
    ) -> Result<Option<RunView>> {
        crate::requireIdempotencyKey(key)?;
        let hash = digest(encode(request)?.as_bytes());
        let row = sqlx::query(concat!(
            "SELECT ",
            runColumns!(),
            ",RequestHash FROM Runs WHERE SessionId=? AND IdemKey=?"
        ))
        .bind(session)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?;
        row.map(|row| {
            if row.get::<String, _>("RequestHash") != hash {
                return Err(Fault::new(
                    "idempotency.conflict",
                    "Idempotency key was used with a different request",
                ));
            }
            runRow(&row)
        })
        .transpose()
    }
    pub async fn acceptRun(
        &self,
        session: &str,
        key: &str,
        request: &RunRequest,
    ) -> Result<(RunView, bool)> {
        self.acceptRunSelected(session, key, request, RunAdmission::default())
            .await
    }
    pub async fn acceptRunSelected(
        &self,
        session: &str,
        key: &str,
        request: &RunRequest,
        admission: RunAdmission<'_>,
    ) -> Result<(RunView, bool)> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let (run, accepted) =
            acceptRunIn(&mut transaction, session, key, request, admission).await?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok((self.run(&run).await?, accepted))
    }
    /// Creates a Session whose lifetime is its first Run and accepts that Run
    /// in the same transaction. Repeating the call with the same Session key
    /// and request returns the original Run.
    pub async fn acceptRunSession(
        &self,
        session: &str,
        workspace: &str,
        snapshot: &SessionSnapshot,
        terms: &crate::SessionTerms,
        caller: &ArmillaryCore::Principals::Caller,
        key: &str,
        request: &RunRequest,
    ) -> Result<(RunView, bool)> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions WHERE Id=?)")
            .bind(session)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if !exists {
            crate::Sessions::insertSession(&mut transaction, session, workspace, snapshot, terms)
                .await?;
        }
        let (run, accepted) = acceptRunIn(
            &mut transaction,
            session,
            key,
            request,
            RunAdmission {
                actor: Some(&caller.actor()),
                caller: Some(caller),
                ..RunAdmission::default()
            },
        )
        .await?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok((self.run(&run).await?, accepted))
    }
}

/// Install the validated head only while it still belongs to this admission.
async fn refreshSession(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    snapshot: &SessionSnapshot,
    model: Option<&VersionRef>,
) -> Result<()> {
    let current: Option<i64> = sqlx::query_scalar("SELECT MAX(c.Revision) FROM Configs c JOIN RecipeMembers m ON m.Id=c.Id AND m.Active=1 WHERE c.Kind='recipes' AND c.Id=?")
                .bind(&snapshot.recipe.id).fetch_one(&mut **transaction).await.map_err(database)?;
    if current != Some(snapshot.recipe.revision as i64) {
        return Err(Fault::new(
            "config.revisionConflict",
            "Recipe changed during admission",
        ));
    }
    sqlx::query("UPDATE Sessions SET Snapshot=?,Model=? WHERE Id=?")
        .bind(encode(snapshot)?)
        .bind(model.map(encode).transpose()?)
        .bind(session)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}

/// Accepts a Run inside the caller's write transaction. Returns the Run ID
/// and whether this call accepted it; a repeated key with the same request
/// returns the Run it accepted before.
async fn acceptRunIn(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    key: &str,
    request: &RunRequest,
    admission: RunAdmission<'_>,
) -> Result<(String, bool)> {
    {
        let RunAdmission {
            actor,
            caller,
            inputs,
            trial,
            refreshed,
        } = admission;
        crate::requireIdempotencyKey(key)?;
        ArmillaryProtocol::ValidateDocument("RunRequest", &json!(request))
            .map_err(|error| Fault::new("run.request", error))?;
        let body = encode(request)?;
        let hash = digest(body.as_bytes());
        if let Some(row) = sqlx::query(concat!(
            "SELECT ",
            runColumns!(),
            ",RequestHash FROM Runs WHERE SessionId=? AND IdemKey=?"
        ))
        .bind(session)
        .bind(key)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        {
            if row.get::<String, _>("RequestHash") != hash {
                return Err(Fault::new(
                    "idempotency.conflict",
                    "Idempotency key was used with a different request",
                ));
            }
            return Ok((row.get("Id"), false));
        }
        if let Some((snapshot, model)) = refreshed {
            refreshSession(transaction, session, snapshot, model).await?;
        }
        let row = sqlx::query("SELECT State,Snapshot FROM Sessions WHERE Id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        if row.get::<String, _>("State") != "active" {
            return Err(Fault::new("session.notActive", "Session is not active"));
        }
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM Runs WHERE SessionId=? AND State IN ('queued','running','awaitingPermission','reconcileRequired')")
            .bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
        if active != 0 {
            return Err(Fault::new(
                "run.active",
                "Session already has an active or unreconciled Run",
            ));
        }
        let unresolved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM Jobs WHERE SessionId=? AND State='reconcileRequired'",
        )
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if unresolved > 0 {
            return Err(Fault::new(
                "job.reconcileRequired",
                "Session has unreconciled jobs",
            ));
        }
        if inputs.is_some() {
            let settling:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Runs r ON r.Id=j.RunId WHERE j.SessionId=? AND r.State!='completed' AND j.State IN ('queued','running','waiting'))")
                .bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
            if settling {
                return Err(Fault::new(
                    "input.settling",
                    "Cancelled Run jobs are still settling",
                ));
            }
        }
        if let Some(parent) = &request.attemptOf {
            let prior: Option<String> =
                sqlx::query_scalar("SELECT Request FROM Runs WHERE Id=? AND SessionId=?")
                    .bind(parent)
                    .bind(session)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(database)?;
            if let Some(prior) = prior {
                let prior: RunRequest = decode(&prior)?;
                if prior.workflow != request.workflow
                    || prior.skill != request.skill
                    || prior.compaction != request.compaction
                {
                    return Err(Fault::new(
                        "workflow.attemptSelector",
                        "A retry must preserve its original workflow, skill or compaction selector",
                    ));
                }
            }
            let state: Option<String> =
                sqlx::query_scalar("SELECT State FROM Runs WHERE Id=? AND SessionId=?")
                    .bind(parent)
                    .bind(session)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(database)?;
            if !matches!(
                state.as_deref(),
                Some("interrupted" | "failed" | "cancelled")
            ) {
                return Err(Fault::new(
                    "run.invalidAttempt",
                    "Attempt must reference an interrupted, failed or cancelled Run in this Session",
                ));
            }
        }
        let latest =
            sqlx::query("SELECT Id,State FROM Runs WHERE SessionId=? ORDER BY rowid DESC LIMIT 1")
                .bind(session)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if let Some(latest) = latest
            && latest.get::<String, _>("State") == "interrupted"
            && request.attemptOf.as_deref() != Some(latest.get::<&str, _>("Id"))
        {
            return Err(Fault::new(
                "run.attemptRequired",
                "Continuing an interrupted Run requires an explicit attemptOf reference",
            )
            .param("runId", latest.get::<String, _>("Id")));
        }
        let run = id();
        let settings = crate::StoredSessionSettings::settingsTransaction(transaction, session).await?;
        let access = match caller {
            Some(ArmillaryCore::Principals::Caller::Principal { access, .. }) => {
                Some(encode(access)?)
            }
            _ => None,
        };
        sqlx::query("INSERT INTO Runs(Id,SessionId,State,Request,Settings,Snapshot,IdemKey,RequestHash,Actor,Authority,AdmittedAccess) VALUES(?,?,'queued',?,?,?,?,?,?,?,?)")
            .bind(&run).bind(session).bind(body).bind(encode(&settings)?).bind(row.get::<String,_>("Snapshot")).bind(key).bind(hash).bind(actor.map(encode).transpose()?).bind(caller.map(|c| encode(&c.actor())).transpose()?).bind(access).execute(&mut **transaction).await.map_err(database)?;
        let mut snapshot = match (
            request.workflow.as_ref().and_then(|w| w.candidate.as_ref()),
            trial,
        ) {
            (None, None) => decode(row.get("Snapshot"))?,
            (Some(_), Some(frozen)) => frozen,
            _ => {
                return Err(Fault::new(
                    "workflow.trialContext",
                    "A trial requires a checked Session context",
                ));
            }
        };
        MemoryFederation::attachContributions(
            transaction,
            session,
            key,
            &run,
            request,
            &mut snapshot,
        )
        .await?;
        sqlx::query("UPDATE Runs SET Snapshot=? WHERE Id=?")
            .bind(encode(&snapshot)?)
            .bind(&run)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        Budgets::admitRun(
            transaction,
            session,
            &run,
            &snapshot.recipe.budget,
            request.attemptOf.as_deref(),
        )
        .await?;
        eventTransaction(
            transaction,
            session,
            Some(&run),
            None,
            "run.accepted",
            json!({"runId":run,"state":"queued","attemptOf":request.attemptOf,"actor":actor}),
        )
        .await?;
        if let Some(items) = inputs {
            for item in items {
                Inputs::consumeInputTransaction(transaction, session, &run, item).await?;
            }
        } else if request.compaction.is_none() {
            let mut message = textMessage("user", &request.input);
            message.blocks.extend(
                crate::Artifacts::attachmentBlocks(
                    transaction,
                    session,
                    request.attachments.as_ref(),
                )
                .await?,
            );
            let snapshot: SessionSnapshot = decode(row.get("Snapshot"))?;
            message.skill = ArmillaryCore::Skills::selected(
                &snapshot,
                &request.input,
                request.skill.as_ref(),
                session,
                false,
            )?;
            messageTransaction(transaction, session, &run, &message).await?;
        }
        Ok((run, true))
    }
}

impl Store {
    pub async fn run(&self, key: &str) -> Result<RunView> {
        let row = sqlx::query(concat!("SELECT ", runColumns!(), " FROM Runs WHERE Id=?"))
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("run.notFound", "Run does not exist"))?;
        runRow(&row)
    }
    pub async fn runSnapshot(&self, key: &str) -> Result<SessionSnapshot> {
        let body: Option<String> = sqlx::query_scalar("SELECT Snapshot FROM Runs WHERE Id=?")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?;
        decode(&body.ok_or_else(|| Fault::new("run.notFound", "Run does not exist"))?)
    }
    /// The Session's latest context reading when `run` is its latest Run and no compaction
    /// was committed after the reading: what idle compaction decides on.
    pub async fn idleCompactionReading(
        &self,
        session: &str,
        run: &str,
    ) -> Result<Option<ArmillaryProtocol::ContextMeasurement>> {
        let latest: Option<String> =
            sqlx::query_scalar("SELECT Id FROM Runs WHERE SessionId=? ORDER BY rowid DESC LIMIT 1")
                .bind(session)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        if latest.as_deref() != Some(run) {
            return Ok(None);
        }
        let reading: Option<String> = sqlx::query_scalar(
            "SELECT measured.Payload FROM Events measured
             WHERE measured.SessionId=?1 AND measured.Kind='extension.context.measured'
               AND NOT EXISTS (SELECT 1 FROM Events committed WHERE committed.SessionId=?1
                 AND committed.Kind='extension.compaction.committed'
                 AND committed.Sequence>measured.Sequence)
             ORDER BY measured.Sequence DESC LIMIT 1",
        )
        .bind(session)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?;
        reading.as_deref().map(decode).transpose()
    }
    /// The Session's queued or running idle compaction that has not reserved a sampling yet:
    /// a new input cancels it instead of waiting for it.
    pub async fn unsampledIdleCompaction(&self, session: &str) -> Result<Option<String>> {
        sqlx::query_scalar(
            "SELECT r.Id FROM Runs r WHERE r.SessionId=? AND r.State IN ('queued','running')
               AND json_extract(r.Request,'$.compaction.origin')='idle'
               AND NOT EXISTS (SELECT 1 FROM BudgetSamples s WHERE s.Owner='run:'||r.Id)
             LIMIT 1",
        )
        .bind(session)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)
    }
    /// Freezes the compaction window settings into a Run that has not started.
    pub async fn setRunCompactionWindow(
        &self,
        key: &str,
        layers: &ArmillaryProtocol::CompactionWindowLayers,
    ) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let body: Option<String> =
            sqlx::query_scalar("SELECT Snapshot FROM Runs WHERE Id=? AND State='queued'")
                .bind(key)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        let Some(body) = body else {
            return Ok(());
        };
        let mut snapshot: SessionSnapshot = decode(&body)?;
        snapshot.compactionWindow = Some(layers.clone());
        sqlx::query("UPDATE Runs SET Snapshot=? WHERE Id=?")
            .bind(encode(&snapshot)?)
            .bind(key)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn decideApproval(&self, key: &str, decision: &str) -> Result<ApprovalView> {
        self.decidePreparedApproval(key, decision, None).await
    }
    pub async fn decidePreparedApproval(
        &self,
        key: &str,
        decision: &str,
        previewDigest: Option<&str>,
    ) -> Result<ApprovalView> {
        self.decideGrantingApproval(key, decision, previewDigest, None, None)
            .await
    }
    /// Decides a request; an approval with a grant also stores the rules the
    /// request suggested.
    pub async fn decideGrantingApproval(
        &self,
        key: &str,
        decision: &str,
        previewDigest: Option<&str>,
        grant: Option<&RuleGrant<'_>>,
        answers: Option<&Vec<String>>,
    ) -> Result<ApprovalView> {
        if sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM WorkflowApprovals WHERE Id=?)",
        )
        .bind(key)
        .fetch_one(&self.pool)
        .await
        .map_err(database)?
        {
            return self
                .decideWorkflowApproval(key, decision, previewDigest, grant)
                .await;
        }
        if !["approve", "deny"].contains(&decision) {
            return Err(Fault::new("approval.invalid", "Invalid approval decision"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT a.Id,a.SessionId,a.RunId,a.Body,a.State,a.Decider,a.Hook,(r.State='awaitingPermission' OR (r.State IN ('queued','running') AND EXISTS(SELECT 1 FROM RunApprovalTurns t WHERE t.RunId=r.Id AND t.CallId=a.CallId))) AND NOT EXISTS(SELECT 1 FROM RunCancelIntents c WHERE c.RunId=r.Id) AND NOT EXISTS(SELECT 1 FROM RunBudgetLinks l JOIN AgentBudgetAccounts b ON b.Id=l.AccountId WHERE l.RunId=r.Id AND julianday(b.DeadlineAt)<=julianday('now')) AS CanDecide FROM Approvals a JOIN Runs r ON r.Id=a.RunId WHERE a.Id=?")
            .bind(key).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(|| Fault::new("approval.notFound","Approval does not exist"))?;
        let mut approval = approvalRow(&row)?;
        if approval.status != "pending" || !row.get::<bool, _>("CanDecide") {
            return Err(Fault::new(
                "approval.expired",
                "Approval is no longer pending",
            ));
        }
        if decision == "approve"
            && let Some(preview) = &approval.preview
            && previewDigest != Some(preview.Digest())
        {
            return Err(Fault::new(
                "approval.previewMismatch",
                "Approval must acknowledge the displayed preview digest",
            ));
        }
        let suggestion = approval.suggestedRules.take();
        approval.status = if decision == "approve" {
            "approved"
        } else {
            "denied"
        }
        .into();
        approval.decider = crate::ApprovalModes::manualDecider()?;
        if let Some(decider) = &mut approval.decider
            && decision == "approve"
            && ArmillaryCore::Dialogue::personal(&approval.call.name)
        {
            decider.answers = answers.cloned();
        }
        sqlx::query(
            "UPDATE ExecutionApprovals SET Decider=?,State=? WHERE OwnerKind='run' AND Id=?",
        )
        .bind(approval.decider.as_ref().map(encode).transpose()?)
        .bind(&approval.status)
        .bind(key)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        eventTransaction(
            &mut transaction,
            &approval.sessionId,
            Some(&approval.runId),
            Some(&approval.call.id),
            "approval.decided",
            json!(approval),
        )
        .await?;
        if let Some(grant) = grant.filter(|_| decision == "approve") {
            PermissionRules::grantTransaction(
                &mut transaction,
                &approval.sessionId,
                suggestion,
                grant,
            )
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(approval)
    }
    /// Resolves every call of the Run without a result by what the operator
    /// says about their effects.
    pub async fn resolveRun(
        &self,
        run: &str,
        outcome: &str,
        note: Option<&str>,
    ) -> Result<RunView> {
        let (code, message) = match outcome {
            "applied" => (
                "tool.effectApplied",
                "The operator confirmed that this call took effect; its output is lost",
            ),
            "notApplied" => (
                "tool.effectNotApplied",
                "The operator confirmed that this call had no effect",
            ),
            _ => (
                "tool.effectUnknown",
                "This call was interrupted and its outcome is unknown; check what it changed before you repeat it",
            ),
        };
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT SessionId,State,(Actor IS NOT NULL AND json_extract(Request,'$.workflow') IS NOT NULL) AS DirectWorkflow FROM Runs WHERE Id=?")
            .bind(run)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("run.notFound", "Run does not exist"))?;
        if row.get::<&str, _>("State") != "reconcileRequired" {
            return Err(Fault::new(
                "run.reconcileConflict",
                "Run does not require effect reconciliation",
            ));
        }
        let session: String = row.get("SessionId");
        let intents: Vec<String> = sqlx::query_scalar(
            "SELECT Request FROM UnresolvedToolAttempts WHERE OwnerKind='run' AND OwnerId=?",
        )
        .bind(run)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        for intent in intents {
            let call: ToolCall = decode(&intent)?;
            let mut content = json!({"error":Fault::new(code, message)});
            if let Some(note) = note {
                content["note"] = json!(note);
            }
            let result = ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name,
                content,
                isError: true,
                artifacts: vec![],
                receipt: None,
            };
            if outcome == "unknown" {
                sqlx::query("UPDATE Calls SET OutcomeUnknown=1 WHERE RunId=? AND CallId=?")
                    .bind(run)
                    .bind(&call.id)
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?;
            }
            if row.get::<bool, _>("DirectWorkflow")
                && call.id == ArmillaryCore::Engine::WORKFLOW_SUBMISSION
            {
                saveResultTransaction(&mut transaction, &session, run, &result).await?;
            } else {
                finishResultTransaction(&mut transaction, &session, run, &result).await?;
            }
            eventTransaction(
                &mut transaction,
                &session,
                Some(run),
                Some(&call.id),
                "extension.reconciliation",
                json!({"callId":call.id,"outcome":outcome,"note":note,"source":"operator"}),
            )
            .await?;
        }
        endReconciliation(&mut transaction, &session, run).await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.run(run).await
    }
    pub async fn reconcile(&self, run: &str, result: &ToolResult, note: &str) -> Result<RunView> {
        if note.trim().is_empty() || note.len() > 4096 {
            return Err(Fault::new(
                "run.reconcileNote",
                "A bounded investigation note is required",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query(concat!("SELECT ", runColumns!(), " FROM Runs WHERE Id=?"))
            .bind(run)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("run.notFound", "Run does not exist"))?;
        let view = runRow(&row)?;
        if view.state != RunState::ReconcileRequired {
            return Err(Fault::new(
                "run.reconcileConflict",
                "Run does not require effect reconciliation",
            ));
        }
        let intent:Option<String>=sqlx::query_scalar("SELECT Request FROM UnresolvedToolAttempts WHERE OwnerKind='run' AND OwnerId=? AND CallId=?").bind(run).bind(&result.callId).fetch_optional(&mut **transaction).await.map_err(database)?;
        let call: ToolCall = decode(&intent.ok_or_else(|| {
            Fault::new(
                "run.reconcileConflict",
                "Call has no unresolved external effect",
            )
        })?)?;
        if result.name != call.name {
            return Err(Fault::new(
                "run.reconcileConflict",
                "Result does not match the recorded tool",
            ));
        }
        for artifact in &result.artifacts {
            self.storedArtifact(&mut **transaction, &view.sessionId, &artifact.id)
                .await?;
        }
        if view.workflow.is_some()
            && view.actor.is_some()
            && result.callId == ArmillaryCore::Engine::WORKFLOW_SUBMISSION
        {
            saveResultTransaction(&mut transaction, &view.sessionId, run, result).await?;
        } else {
            finishResultTransaction(&mut transaction, &view.sessionId, run, result).await?;
        }
        eventTransaction(
            &mut transaction,
            &view.sessionId,
            Some(run),
            Some(&call.id),
            "extension.reconciliation",
            json!({"callId":call.id,"note":note,"source":"operator"}),
        )
        .await?;
        let remaining: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM UnresolvedToolAttempts WHERE OwnerKind='run' AND OwnerId=?",
        )
        .bind(run)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if remaining == 0 {
            endReconciliation(&mut transaction, &view.sessionId, run).await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.run(run).await
    }
    pub async fn recover(&self) -> Result<Vec<RunView>> {
        ResearchLedger::recover(self)
            .await
            .map_err(|error| error.param("recoveryPhase", "research"))?;
        GatewayAccounting::Recovery::recover(self, MemoryFederation::nowMs())
            .await
            .map_err(|error| error.param("recoveryPhase", "gateway"))?;
        self.recoverMemoryContributions()
            .await
            .map_err(|error| error.param("recoveryPhase", "memoryContributions"))?;
        self.recoverWorkflowSteps()
            .await
            .map_err(|error| error.param("recoveryPhase", "workflowSteps"))?;
        self.recoverJobs()
            .await
            .map_err(|error| error.param("recoveryPhase", "jobs"))?;
        let rows = sqlx::query(concat!(
            "SELECT ",
            runColumns!(),
            " FROM Runs WHERE State IN ('queued','running','awaitingPermission')"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        let mut recovered = Vec::new();
        for row in rows {
            let run = runRow(&row)?;
            let unknown: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM UnresolvedToolAttempts WHERE OwnerKind='run' AND OwnerId=?",
            )
            .bind(&run.id)
            .fetch_one(&self.pool)
            .await
            .map_err(database)?;
            let cancelled: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=?)")
                    .bind(&run.id)
                    .fetch_one(&self.pool)
                    .await
                    .map_err(database)?;
            let state = if unknown > 0 {
                RunState::ReconcileRequired
            } else if cancelled {
                RunState::Cancelled
            } else {
                RunState::Interrupted
            };
            self.journal(&run.sessionId, &run.id)
                .transition(
                    state,
                    Some(&Fault::new(
                        "run.interrupted",
                        "Server stopped before this Run finished",
                    )),
                )
                .await?;
            let finalView = self.run(&run.id).await?;
            if matches!(
                finalView.state,
                RunState::Interrupted | RunState::ReconcileRequired | RunState::Cancelled
            ) {
                recovered.push(finalView);
            }
        }
        // A pause request at shutdown is still a pause after recovery.
        for session in self.sessions().await? {
            if session.state == SessionState::Pausing {
                self.setSessionState(&session.id, SessionState::Paused)
                    .await?;
            }
            if session.state == SessionState::Closing {
                self.setSessionState(&session.id, SessionState::Closed)
                    .await?;
            }
        }
        self.recoverAgentRecords()
            .await
            .map_err(|error| error.param("recoveryPhase", "agents"))?;
        Budgets::recover(self)
            .await
            .map_err(|error| error.param("recoveryPhase", "budgets"))?;
        self.recoverInputs()
            .await
            .map_err(|error| error.param("recoveryPhase", "inputs"))?;
        self.recoverCrons(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(database)?
                .as_millis() as u64,
        )
        .await?;
        Ok(recovered)
    }
}
/// The Run's last unknown effect is resolved: the Run ends as interrupted.
async fn endReconciliation(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
) -> Result<()> {
    repairResultsTransaction(transaction, session, run).await?;
    sqlx::query("UPDATE Runs SET State='interrupted' WHERE Id=?")
        .bind(run)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    eventTransaction(
        transaction,
        session,
        Some(run),
        None,
        "run.state",
        json!({"runId":run,"state":"interrupted","reason":"reconciled"}),
    )
    .await?;
    Ok(())
}
/// The dispatched calls of a Run whose outcome is unknown.
fn unresolvedCalls(row: &SqliteRow) -> Result<Option<Vec<UnresolvedCall>>> {
    let Some(intents) = row.get::<Option<String>, _>("Unresolved") else {
        return Ok(None);
    };
    decode::<Vec<Value>>(&intents)?
        .iter()
        .map(|body| {
            Ok(UnresolvedCall {
                call: decode(&body.to_string())?,
                preview: storedPreview(body)?,
            })
        })
        .collect::<Result<_>>()
        .map(Some)
}
pub(crate) fn runRow(row: &SqliteRow) -> Result<RunView> {
    let error: Option<String> = row.get("Error");
    let request: RunRequest = decode(row.get("Request"))?;
    let settings: Option<String> = row.get("Settings");
    Ok(RunView {
        settings: settings.map(|body| decode(&body)).transpose()?,
        unresolved: unresolvedCalls(row)?,
        actor: row
            .get::<Option<&str>, _>("Actor")
            .map(decode)
            .transpose()?,
        controls: request.controls,
        compaction: request.compaction,
        skill: request.skill,
        workflow: request.workflow,
        id: row.get("Id"),
        sessionId: row.get("SessionId"),
        state: decode(&encode(&row.get::<String, _>("State"))?)?,
        createdAt: row.get("CreatedAt"),
        error: error.map(|encoded| decode(&encoded)).transpose()?,
    })
}
pub(crate) fn approvalRow(row: &SqliteRow) -> Result<ApprovalView> {
    let body: Value = decode(row.get("Body"))?;
    let (decider, judgment) = crate::ApprovalModes::rowDecision(row)?;
    let (call, status) = (decode(row.get("Body"))?, row.get::<String, _>("State"));
    let (preview, hook) = (storedPreview(&body)?, crate::Hooks::rowNotice(row)?);
    let request = PermissionRules::Request {
        call: &call,
        preview: preview.as_ref(),
        hook: hook.as_ref(),
    };
    Ok(ApprovalView {
        suggestedRules: request.suggestion(&status),
        id: row.get("Id"),
        sessionId: row.get("SessionId"),
        runId: row.get("RunId"),
        call,
        status,
        preview,
        workflow: None,
        decider,
        judgment,
        hook,
    })
}

impl Store {
    /// The Session a Run, workflow or Agent approval belongs to.
    pub async fn approvalSession(&self, approval: &str) -> Result<String> {
        sqlx::query_scalar("SELECT SessionId FROM ExecutionApprovals WHERE Id=?1")
            .bind(approval)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("approval.notFound", "Approval does not exist"))
    }
}
