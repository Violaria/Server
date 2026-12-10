//! A Session's approval mode. Under `approveAll` each approval request of the
//! Session is stored as approved when it is raised, with the mode as decider;
//! switching to it approves the requests already waiting. Under `auto` a
//! request carries the judgment of the Session's model: one it allows is stored
//! as approved, and one it does not allow keeps the reason in its place of the
//! decider until a person decides.
use super::*;
use ArmillaryCore::Judgment;
use ArmillaryProtocol::{ApprovalDecider, ApprovalMode, SessionApprovalMode};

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
        ExecutionActor::LocalOwner(_) => ArmillaryCore::Principals::LOCAL_OWNER.to_owned(),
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
        reason: None,
        answers: None,
    }))
}
/// How a request was decided, and why automatic mode left it to a person.
pub(crate) fn rowDecision(row: &SqliteRow) -> Result<(Option<ApprovalDecider>, Option<String>)> {
    Ok(match rowDecider(row)? {
        Some(decider) if decider.kind == AUTO && row.get::<&str, _>("State") != "approved" => {
            (None, decider.reason)
        }
        decider => (decider, None),
    })
}
/// Reads the persisted manual or automatic decision.
pub(crate) fn rowDecider(row: &SqliteRow) -> Result<Option<ApprovalDecider>> {
    row.try_get::<Option<String>, _>("Decider")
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
            mode: decode(&encode(&row.get::<String, _>("Mode"))?)?,
            setBy: Some(row.get("SetBy")),
            setAtUnixMs: Some(row.get::<i64, _>("SetAt") as u64),
        }),
        None => Ok(askMode()),
    }
}

pub(crate) async fn approvalModeTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<SessionApprovalMode> {
    let row = sqlx::query("SELECT Mode,SetBy,SetAt FROM SessionApprovalModes WHERE SessionId=?")
        .bind(session)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
    modeRow(row)
}

/// The kind of a decider that is automatic mode's judgment.
const AUTO: &str = "autoMode";

/// How a request raised now is stored.
pub(crate) struct Raised {
    pub approved: bool,
    /// Who approved it, or the judgment that did not.
    pub decider: Option<ApprovalDecider>,
}
impl Raised {
    pub fn state(&self) -> &'static str {
        if self.approved { "approved" } else { "pending" }
    }
    /// The decider and the judgment its view shows.
    pub fn shown(self) -> (Option<ApprovalDecider>, Option<String>) {
        if self.approved {
            (self.decider, None)
        } else {
            (None, self.decider.and_then(|decider| decider.reason))
        }
    }
}
/// Decides a request raised now by the Session's mode, its permission rules and
/// the judgment it carries. A request that replaces another is for a person.
pub(crate) async fn raised(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    request: &PermissionRules::Request<'_>,
    judgment: Option<&Judgment>,
    stale: bool,
) -> Result<Raised> {
    if stale {
        return Ok(Raised {
            approved: false,
            decider: None,
        });
    }
    if let Some(decider) = automaticDecider(transaction, session, request).await? {
        return Ok(Raised {
            approved: true,
            decider: Some(decider),
        });
    }
    let mode = approvalModeTransaction(transaction, session).await?;
    let judged = judgment.filter(|_| judgeable(&mode, request));
    Ok(Raised {
        approved: judged.is_some_and(|judgment| judgment.allowed),
        decider: judged.map(|judgment| ApprovalDecider {
            kind: AUTO.into(),
            setBy: mode.setBy.unwrap_or_default(),
            setAtUnixMs: mode.setAtUnixMs.unwrap_or_default(),
            actor: None,
            rule: None,
            reason: Some(judgment.reason.clone()),
            answers: None,
        }),
    })
}
/// Whether automatic mode may decide `request`.
fn judgeable(mode: &SessionApprovalMode, request: &PermissionRules::Request<'_>) -> bool {
    mode.mode == ApprovalMode::Auto
        && request.hook.is_none()
        && !ArmillaryCore::Dialogue::personal(&request.call.name)
}
/// Whether a request is judged before it is raised.
pub(crate) async fn judges(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    request: &PermissionRules::Request<'_>,
) -> Result<bool> {
    let mode = approvalModeTransaction(transaction, session).await?;
    if !judgeable(&mode, request) {
        return Ok(false);
    }
    let rules = PermissionRules::rulesTransaction(transaction, session).await?;
    Ok(request.decider(&rules).is_none())
}

/// The decider that approves a request raised now: the Session's `approveAll`
/// mode or a permission rule.
pub(crate) async fn automaticDecider(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    request: &PermissionRules::Request<'_>,
) -> Result<Option<ApprovalDecider>> {
    if ArmillaryCore::Dialogue::personal(&request.call.name) {
        return Ok(None);
    }
    let mode = approvalModeTransaction(transaction, session).await?;
    if let Some(decider) = decider(&mode) {
        return Ok(Some(decider));
    }
    let rules = PermissionRules::rulesTransaction(transaction, session).await?;
    Ok(request.decider(&rules))
}

fn decider(mode: &SessionApprovalMode) -> Option<ApprovalDecider> {
    (mode.mode == ApprovalMode::ApproveAll).then(|| ApprovalDecider {
        kind: "approvalMode".into(),
        setBy: mode.setBy.clone().unwrap_or_default(),
        setAtUnixMs: mode.setAtUnixMs.unwrap_or_default(),
        actor: None,
        rule: None,
        reason: None,
        answers: None,
    })
}

impl Store {
    /// Who approved a call of a Run, with the answers they gave.
    pub async fn callDecider(&self, run: &str, call: &str) -> Result<Option<ApprovalDecider>> {
        let row = sqlx::query("SELECT Decider FROM ExecutionApprovals WHERE OwnerKind='run' AND RunId=? AND CallId=? AND State='approved'")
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
            sqlx::query("SELECT Mode,SetBy,SetAt FROM SessionApprovalModes WHERE SessionId=?")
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
        let parsed: ApprovalMode = decode(&encode(&mode)?).map_err(|_| {
            Fault::new(
                "approvalMode.invalid",
                "Expected ask, approveAll, plan or auto",
            )
        })?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let state: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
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
        sqlx::query("INSERT INTO SessionApprovalModes(SessionId,Mode,SetBy,SetAt) VALUES(?,?,?,?) ON CONFLICT(SessionId) DO UPDATE SET Mode=excluded.Mode,SetBy=excluded.SetBy,SetAt=excluded.SetAt")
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
                (!ArmillaryCore::Dialogue::personal(&request.call.name)).then(|| decider.clone())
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
    decide: &(dyn Fn(&PermissionRules::Request<'_>) -> Option<ApprovalDecider> + Sync),
) -> Result<()> {
    let runs = sqlx::query("SELECT a.* FROM Approvals a JOIN Runs r ON r.Id=a.RunId WHERE a.SessionId=? AND a.State='pending' AND r.State='awaitingPermission'")
        .bind(session)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
    for row in runs {
        let mut view = Runs::approvalRow(&row)?;
        let Some(decider) = decide(&PermissionRules::Request {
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
        sqlx::query("UPDATE ExecutionApprovals SET State='approved',Decider=? WHERE OwnerKind='run' AND Id=?")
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
    let workflows = sqlx::query("SELECT a.* FROM WorkflowApprovals a JOIN Jobs j ON j.Id=a.JobId JOIN WorkflowSteps w ON w.JobId=a.JobId AND w.StepPath=a.StepPath WHERE a.SessionId=? AND a.State='pending' AND a.Consumed=0 AND j.SessionId=a.SessionId AND j.RunId=a.RunId AND j.State IN ('queued','running','waiting') AND j.CancelRequested=0 AND w.Attempt=a.Attempt AND w.State IN ('running','waiting') AND EXISTS(SELECT 1 FROM WorkflowWaits t WHERE t.JobId=a.JobId AND t.StepPath=a.StepPath AND t.Kind='approval' AND json_extract(t.Config,'$.approvalId')=a.Id AND t.State='waiting' AND ? BETWEEN t.CreatedMs AND t.DeadlineMs-1)")
        .bind(session).bind(nowMs()?)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
    for row in workflows {
        let mut view = Activities::Approvals::approvalRow(&row)?;
        let Some(decider) = decide(&PermissionRules::Request {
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
        sqlx::query("UPDATE ExecutionApprovals SET State='approved',Decider=? WHERE OwnerKind='workflow' AND Id=?")
            .bind(&encoded)
            .bind(&view.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        Activities::Approvals::wakeApproval(transaction, &row).await?;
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
    let agents = sqlx::query("SELECT a.* FROM AgentApprovals a JOIN AgentExecutions e ON e.Id=a.ExecutionId AND e.AgentId=a.AgentId AND e.SessionId=a.SessionId AND e.Epoch=a.Epoch WHERE a.SessionId=? AND a.State='pending' AND a.Consumed=0 AND e.State='running'")
        .bind(session)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
    for row in agents {
        let mut view = Agents::Approvals::view(&row)?;
        let Some(decider) = decide(&PermissionRules::Request {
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
        sqlx::query("UPDATE ExecutionApprovals SET State='approved',Decider=? WHERE OwnerKind='agent' AND Id=?")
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
