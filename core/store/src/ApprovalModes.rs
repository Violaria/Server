//! A Session's approval mode. Under `approveAll` each approval request of the
//! Session is stored as approved when it is raised, with the mode as decider;
//! switching to it approves the requests already waiting. Under `auto` a
//! request carries the judgment of the Session's model: one it allows is stored
//! as approved, and one it does not allow keeps the reason in its place of the
//! decider until a person decides.
use super::*;
use ArmillaryProtocol::{ApprovalDecider, ApprovalMode, SessionApprovalMode};
use ArmillaryServerPorts::Judgment;

pub(crate) fn NowMs() -> Result<i64> {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(Database)?
            .as_millis(),
    )
    .map_err(Database)
}

/// Sending a message and deleting something for good stay on screen for the
/// review interval before they can be approved.
fn Reviewed(Call: &ToolCall, Preview: Option<&ToolPreview>) -> bool {
    ArmillaryServerPorts::ScreenImage::Deletes(&Call.Name)
        || matches!(Preview, Some(ToolPreview::Phone(Plan)) if Plan.Phone.Action == ArmillaryProtocol::PhoneAction::SendMessage)
}

/// All execution owners use the original pending request in the decision
/// transaction. A refused early approval must never turn into a delayed one.
pub(crate) async fn CheckDecision(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
    Decision: &str,
    (Call, Preview): (&ToolCall, Option<&ToolPreview>),
    PreviewDigest: Option<&str>,
) -> Result<&'static str> {
    match Decision {
        "Deny" => return Ok("Denied"),
        "Approve" => {}
        _ => return Err(Fault::New("Approval.Decision", "Expected approve or deny")),
    }
    if let Some(Preview) = Preview
        && PreviewDigest != Some(Preview.Digest())
    {
        return Err(Fault::New(
            "Approval.PreviewMismatch",
            "Approval must acknowledge the displayed preview digest",
        ));
    }
    if Reviewed(Call, Preview) {
        let Requested: Option<i64> = sqlx::query_scalar(
            "SELECT RequestedMs FROM ExecutionApprovals WHERE Id=? AND State='Pending'",
        )
        .bind(Id)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Started = Requested.ok_or_else(|| Database("Missing approval request time"))?;
        let Interval = ArmillaryProtocol::LimitSensitiveReviewSeconds as i64 * 1000;
        let Elapsed = NowMs()?.saturating_sub(Started).max(0);
        if Elapsed < Interval {
            return Err(Fault::New(
                "Approval.ReviewPending",
                "Review the exact request before approving this operation",
            )
            .Param("RemainingMs", Interval - Elapsed));
        }
    }
    Ok("Approved")
}

pub(crate) fn ManualDecider() -> Result<Option<ApprovalDecider>> {
    let Some(Actor) = CommandActor() else {
        return Ok(None);
    };
    let SetBy = match &Actor {
        ExecutionActor::LocalOwner(_) => ArmillaryServerPorts::Principals::LocalOwner.to_owned(),
        ExecutionActor::Operator(Operator) => Operator.PrincipalId.clone(),
        _ => {
            return Err(Database(
                "A manual decision requires an authenticated operator",
            ));
        }
    };
    Ok(Some(ApprovalDecider {
        Kind: "Operator".into(),
        SetBy,
        SetAtUnixMs: NowMs()? as u64,
        Actor: Some(Actor),
        Rule: None,
        Reason: None,
        Answers: None,
    }))
}
/// How a request was decided, and why automatic mode left it to a person.
pub(crate) fn RowDecision(Row: &SqliteRow) -> Result<(Option<ApprovalDecider>, Option<String>)> {
    Ok(match RowDecider(Row)? {
        Some(Decider) if Decider.Kind == Auto && Row.get::<&str, _>("State") != "Approved" => {
            (None, Decider.Reason)
        }
        Decider => (Decider, None),
    })
}
/// Reads the persisted manual or automatic decision.
pub(crate) fn RowDecider(Row: &SqliteRow) -> Result<Option<ApprovalDecider>> {
    Row.try_get::<Option<String>, _>("Decider")
        .ok()
        .flatten()
        .map(|Body| Decode(&Body))
        .transpose()
}

/// The mode of a Session that never set one.
pub(crate) fn AskMode() -> SessionApprovalMode {
    SessionApprovalMode {
        Mode: ApprovalMode::Ask,
        SetBy: None,
        SetAtUnixMs: None,
    }
}

fn ModeRow(Row: Option<SqliteRow>) -> Result<SessionApprovalMode> {
    match Row {
        Some(Row) => Ok(SessionApprovalMode {
            Mode: Decode(&Encode(&Row.get::<String, _>("Mode"))?)?,
            SetBy: Some(Row.get("SetBy")),
            SetAtUnixMs: Some(Row.get::<i64, _>("SetAt") as u64),
        }),
        None => Ok(AskMode()),
    }
}

pub(crate) async fn ApprovalModeTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<SessionApprovalMode> {
    let Row = sqlx::query("SELECT Mode,SetBy,SetAt FROM SessionApprovalModes WHERE SessionId=?")
        .bind(Session)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
    ModeRow(Row)
}

/// The kind of a decider that is automatic mode's judgment.
const Auto: &str = "AutoMode";

/// How a request raised now is stored.
pub(crate) struct Raised {
    pub Approved: bool,
    /// Who approved it, or the judgment that did not.
    pub Decider: Option<ApprovalDecider>,
}
impl Raised {
    pub fn State(&self) -> &'static str {
        if self.Approved { "Approved" } else { "Pending" }
    }
    /// The decider and the judgment its view shows.
    pub fn Shown(self) -> (Option<ApprovalDecider>, Option<String>) {
        if self.Approved {
            (self.Decider, None)
        } else {
            (None, self.Decider.and_then(|Decider| Decider.Reason))
        }
    }
}
/// Decides a request raised now by the Session's mode, its permission rules and
/// the judgment it carries. A request that replaces another is for a person.
pub(crate) async fn Raised(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Request: &PermissionRules::Request<'_>,
    Judgment: Option<&Judgment>,
    Stale: bool,
) -> Result<Raised> {
    if Stale {
        return Ok(Raised {
            Approved: false,
            Decider: None,
        });
    }
    if let Some(Decider) = AutomaticDecider(Transaction, Session, Request).await? {
        return Ok(Raised {
            Approved: true,
            Decider: Some(Decider),
        });
    }
    let Mode = ApprovalModeTransaction(Transaction, Session).await?;
    let Judged = Judgment.filter(|_| Judgeable(&Mode, Request));
    Ok(Raised {
        Approved: Judged.is_some_and(|Judgment| Judgment.Allowed),
        Decider: Judged
            .map(|Judgment| ModeDecider(&Mode, Auto, Some(Judgment.Reason.clone())))
            .transpose()?,
    })
}
/// Whether automatic mode may decide `request`.
fn Judgeable(Mode: &SessionApprovalMode, Request: &PermissionRules::Request<'_>) -> bool {
    Mode.Mode == ApprovalMode::Auto && Request.Hook.is_none() && !Request.OperatorOnly()
}
/// Whether a request is judged before it is raised.
pub(crate) async fn Judges(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Request: &PermissionRules::Request<'_>,
) -> Result<bool> {
    let Mode = ApprovalModeTransaction(Transaction, Session).await?;
    if !Judgeable(&Mode, Request) {
        return Ok(false);
    }
    let Rules = PermissionRules::RulesTransaction(Transaction, Session).await?;
    Ok(Request.Decider(&Rules).is_none())
}

/// The decider that approves a request raised now: the Session's `approveAll`
/// mode or a permission rule.
pub(crate) async fn AutomaticDecider(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Request: &PermissionRules::Request<'_>,
) -> Result<Option<ApprovalDecider>> {
    if Request.OperatorOnly() {
        return Ok(None);
    }
    let Mode = ApprovalModeTransaction(Transaction, Session).await?;
    if let Some(Decider) = Decider(&Mode)? {
        return Ok(Some(Decider));
    }
    let Rules = PermissionRules::RulesTransaction(Transaction, Session).await?;
    Ok(Request.Decider(&Rules))
}

fn Decider(Mode: &SessionApprovalMode) -> Result<Option<ApprovalDecider>> {
    (Mode.Mode == ApprovalMode::ApproveAll)
        .then(|| ModeDecider(Mode, "ApprovalMode", None))
        .transpose()
}

fn ModeDecider(
    Mode: &SessionApprovalMode,
    Kind: &str,
    Reason: Option<String>,
) -> Result<ApprovalDecider> {
    Ok(ApprovalDecider {
        Kind: Kind.into(),
        SetBy: Mode
            .SetBy
            .clone()
            .ok_or_else(|| Database("Missing approval mode actor"))?,
        SetAtUnixMs: Mode
            .SetAtUnixMs
            .ok_or_else(|| Database("Missing approval mode timestamp"))?,
        Actor: None,
        Rule: None,
        Reason,
        Answers: None,
    })
}

impl Store {
    /// Who approved a call of a Run, with the answers they gave.
    pub async fn CallDecider(&self, Run: &str, Call: &str) -> Result<Option<ApprovalDecider>> {
        let Row = sqlx::query("SELECT Decider FROM ExecutionApprovals WHERE OwnerKind='Run' AND RunId=? AND CallId=? AND State='Approved'")
            .bind(Run)
            .bind(Call)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?;
        Row.map(|Row| RowDecider(&Row))
            .transpose()
            .map(Option::flatten)
    }
    pub async fn ApprovalMode(&self, Session: &str) -> Result<SessionApprovalMode> {
        let Row =
            sqlx::query("SELECT Mode,SetBy,SetAt FROM SessionApprovalModes WHERE SessionId=?")
                .bind(Session)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        ModeRow(Row)
    }

    /// Sets the mode, announces it as `session.approvalMode`, and under
    /// `approveAll` approves the Session's waiting requests in the same
    /// transaction.
    pub async fn SetApprovalMode(
        &self,
        Session: &str,
        Mode: &str,
        SetBy: &str,
    ) -> Result<SessionApprovalMode> {
        let Parsed: ApprovalMode = Decode(&Encode(&Mode)?).map_err(|_| {
            Fault::New(
                "ApprovalMode.Invalid",
                "Expected Ask, ApproveAll, Plan or Auto",
            )
        })?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let State: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
        match State.as_deref() {
            None => return Err(Fault::New("Session.NotFound", "Session does not exist")),
            Some("Closing" | "Closed") => {
                return Err(Fault::New("Session.NotActive", "Session is closed"));
            }
            _ => {}
        }
        let Timestamp = NowMs()?;
        let Value = SessionApprovalMode {
            Mode: Parsed,
            SetBy: Some(SetBy.into()),
            SetAtUnixMs: Some(Timestamp as u64),
        };
        sqlx::query("INSERT INTO SessionApprovalModes(SessionId,Mode,SetBy,SetAt) VALUES(?,?,?,?) ON CONFLICT(SessionId) DO UPDATE SET Mode=excluded.Mode,SetBy=excluded.SetBy,SetAt=excluded.SetAt")
            .bind(Session)
            .bind(Mode)
            .bind(SetBy)
            .bind(Timestamp)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            None,
            None,
            "Session.ApprovalMode",
            json!(Value),
        )
        .await?;
        if let Some(Decider) = Decider(&Value)? {
            ApprovePending(&mut Transaction, Session, &|Request| {
                (!Request.OperatorOnly()).then(|| Decider.clone())
            })
            .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Value)
    }
}

/// Approves the Session's waiting requests that `decide` names a decider for.
pub(crate) async fn ApprovePending(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Decide: &(dyn Fn(&PermissionRules::Request<'_>) -> Option<ApprovalDecider> + Sync),
) -> Result<()> {
    let Runs = sqlx::query("SELECT a.* FROM Approvals a JOIN Runs r ON r.Id=a.RunId WHERE a.SessionId=? AND a.State='Pending' AND r.State='AwaitingPermission'")
        .bind(Session)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
    for Row in Runs {
        let mut View = Runs::ApprovalRow(&Row)?;
        let Some(Decider) = Decide(&PermissionRules::Request {
            Call: &View.Call,
            Preview: View.Preview.as_ref(),
            Hook: View.Hook.as_ref(),
        }) else {
            continue;
        };
        let Encoded = Encode(&Decider)?;
        View.Status = "Approved".into();
        View.Decider = Some(Decider);
        View.SuggestedRules = None;
        sqlx::query("UPDATE ExecutionApprovals SET State='Approved',Decider=? WHERE OwnerKind='Run' AND Id=?")
            .bind(&Encoded)
            .bind(&View.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        EventTransaction(
            Transaction,
            Session,
            Some(&View.RunId),
            Some(&View.Call.Id),
            "Approval.Decided",
            json!(View),
        )
        .await?;
    }
    let Workflows = sqlx::query("SELECT a.* FROM WorkflowApprovals a JOIN Jobs j ON j.Id=a.JobId JOIN WorkflowSteps w ON w.JobId=a.JobId AND w.StepPath=a.StepPath WHERE a.SessionId=? AND a.State='Pending' AND a.Consumed=0 AND j.SessionId=a.SessionId AND j.RunId=a.RunId AND j.State IN ('Queued','Running','Waiting') AND j.CancelRequested=0 AND w.Attempt=a.Attempt AND w.State IN ('Running','Waiting') AND EXISTS(SELECT 1 FROM WorkflowWaits t WHERE t.JobId=a.JobId AND t.StepPath=a.StepPath AND t.Kind='Approval' AND json_extract(t.Config,'$.ApprovalId')=a.Id AND t.State='Waiting' AND ? BETWEEN t.CreatedMs AND t.DeadlineMs-1)")
        .bind(Session).bind(NowMs()?)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
    for Row in Workflows {
        let mut View = Activities::Approvals::ApprovalRow(&Row)?;
        let Some(Decider) = Decide(&PermissionRules::Request {
            Call: &View.Call,
            Preview: View.Preview.as_ref(),
            Hook: View.Hook.as_ref(),
        }) else {
            continue;
        };
        let Encoded = Encode(&Decider)?;
        View.Status = "Approved".into();
        View.Decider = Some(Decider);
        View.SuggestedRules = None;
        sqlx::query("UPDATE ExecutionApprovals SET State='Approved',Decider=? WHERE OwnerKind='Workflow' AND Id=?")
            .bind(&Encoded)
            .bind(&View.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Activities::Approvals::WakeApproval(Transaction, &Row).await?;
        EventTransaction(
            Transaction,
            Session,
            None,
            Some(&View.Call.Id),
            "Approval.Decided",
            json!(View),
        )
        .await?;
    }
    let Agents = sqlx::query("SELECT a.* FROM AgentApprovals a JOIN AgentExecutions e ON e.Id=a.ExecutionId AND e.AgentId=a.AgentId AND e.SessionId=a.SessionId AND e.Epoch=a.Epoch WHERE a.SessionId=? AND a.State='Pending' AND a.Consumed=0 AND e.State='Running'")
        .bind(Session)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
    for Row in Agents {
        let mut View = Agents::Approvals::View(&Row)?;
        let Some(Decider) = Decide(&PermissionRules::Request {
            Call: &View.Call,
            Preview: View.Preview.as_ref(),
            Hook: View.Hook.as_ref(),
        }) else {
            continue;
        };
        let Encoded = Encode(&Decider)?;
        View.Status = "Approved".into();
        View.Decider = Some(Decider);
        View.SuggestedRules = None;
        sqlx::query("UPDATE ExecutionApprovals SET State='Approved',Decider=? WHERE OwnerKind='Agent' AND Id=?")
            .bind(&Encoded)
            .bind(&View.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        EventTransaction(
            Transaction,
            Session,
            None,
            None,
            "Extension.Agent.Approval.Decided",
            json!(View),
        )
        .await?;
    }
    Ok(())
}
