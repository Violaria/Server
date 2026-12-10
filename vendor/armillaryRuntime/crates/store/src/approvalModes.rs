//! A Session's approval mode. Under `approveAll` each approval request of the
//! Session is stored as approved when it is raised, with the mode as decider;
//! switching to it approves the requests already waiting.
use super::*;
use armillaryProtocol::{ApprovalDecider, ApprovalMode, SessionApprovalMode};

pub(crate) fn nowMs() -> Result<i64> {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(database)?
            .as_millis(),
    )
    .map_err(database)
}

pub(crate) fn manualDecider() -> Result<Option<ApprovalDecider>> {
    let Some(actor) = commandActor() else {
        return Ok(None);
    };
    let setBy = match &actor {
        ExecutionActor::LocalOwner(_) => armillaryCore::principals::LOCAL_OWNER.to_owned(),
        ExecutionActor::Operator(operator) => operator.principalId.clone(),
        _ => {
            return Err(database(
                "A manual decision requires an authenticated operator",
            ));
        }
    };
    Ok(Some(ApprovalDecider {
        kind: "operator".into(),
        setBy,
        setAtUnixMs: nowMs()? as u64,
        actor: Some(actor),
        rule: None,
        answers: None,
    }))
}
/// Reads the persisted manual or automatic decision.
pub(crate) fn rowDecider(row: &SqliteRow) -> Result<Option<ApprovalDecider>> {
    row.try_get::<Option<String>, _>("decider")
        .ok()
        .flatten()
        .map(|body| decode(&body))
        .transpose()
}

/// The mode of a Session that never set one.
pub(crate) fn askMode() -> SessionApprovalMode {
    SessionApprovalMode {
        mode: ApprovalMode::Ask,
        setBy: None,
        setAtUnixMs: None,
    }
}

fn modeRow(row: Option<SqliteRow>) -> Result<SessionApprovalMode> {
    match row {
        Some(row) => Ok(SessionApprovalMode {
            mode: decode(&encode(&row.get::<String, _>("mode"))?)?,
            setBy: Some(row.get("setBy")),
            setAtUnixMs: Some(row.get::<i64, _>("setAt") as u64),
        }),
        None => Ok(askMode()),
    }
}

pub(crate) async fn approvalModeTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<SessionApprovalMode> {
    let row = sqlx::query("SELECT mode,setBy,setAt FROM sessionApprovalModes WHERE sessionId=?")
        .bind(session)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
    modeRow(row)
}

/// The decider that approves a request raised now: the Session's `approveAll`
/// mode or a permission rule.
pub(crate) async fn automaticDecider(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    request: &permissionRules::Request<'_>,
) -> Result<Option<ApprovalDecider>> {
    if armillaryCore::dialogue::personal(&request.call.name) {
        return Ok(None);
    }
    let mode = approvalModeTransaction(transaction, session).await?;
    if let Some(decider) = decider(&mode) {
        return Ok(Some(decider));
    }
    let rules = permissionRules::rulesTransaction(transaction, session).await?;
    Ok(request.decider(&rules))
}

fn decider(mode: &SessionApprovalMode) -> Option<ApprovalDecider> {
    (mode.mode == ApprovalMode::ApproveAll).then(|| ApprovalDecider {
        kind: "approvalMode".into(),
        setBy: mode.setBy.clone().unwrap_or_default(),
        setAtUnixMs: mode.setAtUnixMs.unwrap_or_default(),
        actor: None,
        rule: None,
        answers: None,
    })
}

impl Store {
    /// Who approved a call of a Run, with the answers they gave.
    pub async fn callDecider(&self, run: &str, call: &str) -> Result<Option<ApprovalDecider>> {
        let row = sqlx::query("SELECT decider FROM executionApprovals WHERE ownerKind='run' AND runId=? AND callId=? AND state='approved'")
            .bind(run)
            .bind(call)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?;
        row.map(|row| rowDecider(&row))
            .transpose()
            .map(Option::flatten)
    }
    pub async fn approvalMode(&self, session: &str) -> Result<SessionApprovalMode> {
        let row =
            sqlx::query("SELECT mode,setBy,setAt FROM sessionApprovalModes WHERE sessionId=?")
                .bind(session)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        modeRow(row)
    }

    /// Sets the mode, announces it as `session.approvalMode`, and under
    /// `approveAll` approves the Session's waiting requests in the same
    /// transaction.
    pub async fn setApprovalMode(
        &self,
        session: &str,
        mode: &str,
        setBy: &str,
    ) -> Result<SessionApprovalMode> {
        let parsed: ApprovalMode = decode(&encode(&mode)?)
            .map_err(|_| Fault::new("approvalMode.invalid", "Expected ask, approveAll or plan"))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let state: Option<String> = sqlx::query_scalar("SELECT state FROM sessions WHERE id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        match state.as_deref() {
            None => return Err(Fault::new("session.notFound", "Session does not exist")),
            Some("closing" | "closed") => {
                return Err(Fault::new("session.notActive", "Session is closed"));
            }
            _ => {}
        }
        let value = SessionApprovalMode {
            mode: parsed,
            setBy: Some(setBy.into()),
            setAtUnixMs: Some(nowMs()? as u64),
        };
        sqlx::query("INSERT INTO sessionApprovalModes(sessionId,mode,setBy,setAt) VALUES(?,?,?,?) ON CONFLICT(sessionId) DO UPDATE SET mode=excluded.mode,setBy=excluded.setBy,setAt=excluded.setAt")
            .bind(session)
            .bind(mode)
            .bind(setBy)
            .bind(value.setAtUnixMs.unwrap_or_default() as i64)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "session.approvalMode",
            json!(value),
        )
        .await?;
        if let Some(decider) = decider(&value) {
            approvePending(&mut transaction, session, &|request| {
                (!armillaryCore::dialogue::personal(&request.call.name)).then(|| decider.clone())
            })
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(value)
    }
}

/// Approves the Session's waiting requests that `decide` names a decider for.
pub(crate) async fn approvePending(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    decide: &(dyn Fn(&permissionRules::Request<'_>) -> Option<ApprovalDecider> + Sync),
) -> Result<()> {
    let runs = sqlx::query("SELECT a.* FROM approvals a JOIN runs r ON r.id=a.runId WHERE a.sessionId=? AND a.state='pending' AND r.state='awaitingPermission'")
        .bind(session)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
    for row in runs {
        let mut view = runs::approvalRow(&row)?;
        let Some(decider) = decide(&permissionRules::Request {
            call: &view.call,
            preview: view.preview.as_ref(),
            hook: view.hook.as_ref(),
        }) else {
            continue;
        };
        let encoded = encode(&decider)?;
        view.status = "approved".into();
        view.decider = Some(decider);
        view.suggestedRules = None;
        sqlx::query("UPDATE executionApprovals SET state='approved',decider=? WHERE ownerKind='run' AND id=?")
            .bind(&encoded)
            .bind(&view.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        eventTransaction(
            transaction,
            session,
            Some(&view.runId),
            Some(&view.call.id),
            "approval.decided",
            json!(view),
        )
        .await?;
    }
    let workflows = sqlx::query("SELECT a.* FROM workflowApprovals a JOIN jobs j ON j.id=a.jobId JOIN workflowSteps w ON w.jobId=a.jobId AND w.stepPath=a.stepPath WHERE a.sessionId=? AND a.state='pending' AND a.consumed=0 AND j.sessionId=a.sessionId AND j.runId=a.runId AND j.state IN ('queued','running','waiting') AND j.cancelRequested=0 AND w.attempt=a.attempt AND w.state IN ('running','waiting') AND EXISTS(SELECT 1 FROM workflowWaits t WHERE t.jobId=a.jobId AND t.stepPath=a.stepPath AND t.kind='approval' AND json_extract(t.config,'$.approvalId')=a.id AND t.state='waiting' AND ? BETWEEN t.createdMs AND t.deadlineMs-1)")
        .bind(session).bind(nowMs()?)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
    for row in workflows {
        let mut view = activities::approvals::approvalRow(&row)?;
        let Some(decider) = decide(&permissionRules::Request {
            call: &view.call,
            preview: view.preview.as_ref(),
            hook: view.hook.as_ref(),
        }) else {
            continue;
        };
        let encoded = encode(&decider)?;
        view.status = "approved".into();
        view.decider = Some(decider);
        view.suggestedRules = None;
        sqlx::query("UPDATE executionApprovals SET state='approved',decider=? WHERE ownerKind='workflow' AND id=?")
            .bind(&encoded)
            .bind(&view.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        activities::approvals::wakeApproval(transaction, &row).await?;
        eventTransaction(
            transaction,
            session,
            None,
            Some(&view.call.id),
            "approval.decided",
            json!(view),
        )
        .await?;
    }
    let agents = sqlx::query("SELECT a.* FROM agentApprovals a JOIN agentExecutions e ON e.id=a.executionId AND e.agentId=a.agentId AND e.sessionId=a.sessionId AND e.epoch=a.epoch WHERE a.sessionId=? AND a.state='pending' AND a.consumed=0 AND e.state='running'")
        .bind(session)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
    for row in agents {
        let mut view = agents::approvals::view(&row)?;
        let Some(decider) = decide(&permissionRules::Request {
            call: &view.call,
            preview: view.preview.as_ref(),
            hook: view.hook.as_ref(),
        }) else {
            continue;
        };
        let encoded = encode(&decider)?;
        view.status = "approved".into();
        view.decider = Some(decider);
        view.suggestedRules = None;
        sqlx::query("UPDATE executionApprovals SET state='approved',decider=? WHERE ownerKind='agent' AND id=?")
            .bind(&encoded)
            .bind(&view.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        eventTransaction(
            transaction,
            session,
            None,
            None,
            "extension.agent.approval.decided",
            json!(view),
        )
        .await?;
    }
    Ok(())
}
