//! Permission rules: the requests a Host approves when they are raised.
use super::*;
use ArmillaryProtocol::{ApprovalDecider, PermissionRule, PermissionRuleView};
use ArmillaryServerPorts::PermissionRules::{Covering, Suggested};

/// The most rules a Workspace keeps, with those of its Sessions.
const WorkspaceRules: i64 = 256;

/// A decision that also stores the request's suggested rules.
pub struct RuleGrant<'a> {
    /// `session` or `workspace`.
    pub Scope: &'a str,
    pub CreatedBy: &'a str,
}

/// What an approval request is about.
pub(crate) struct Request<'a> {
    pub Call: &'a ToolCall,
    pub Preview: Option<&'a ToolPreview>,
    pub Hook: Option<&'a HookNotice>,
}
impl Request<'_> {
    /// Operator-only requests are never satisfied by saved rules, a mode
    /// change or an automatic judgment. The preview comes from preparation.
    pub fn OperatorOnly(&self) -> bool {
        ArmillaryServerPorts::Dialogue::Personal(&self.Call.Name)
            || ArmillaryServerPorts::ScreenImage::Deletes(&self.Call.Name)
            || matches!(self.Preview, Some(ToolPreview::Phone(_)))
    }

    /// The rules that would cover a request of this status.
    pub fn Suggestion(&self, Status: &str) -> Option<Vec<PermissionRule>> {
        if Status != "Pending" || self.Hook.is_some() || self.OperatorOnly() {
            return None;
        }
        Some(Suggested(self.Call, self.Preview)).filter(|Rules| !Rules.is_empty())
    }
    /// The decider when `rules` cover the request. A hook's request is for a
    /// person.
    pub fn Decider(&self, Rules: &[PermissionRuleView]) -> Option<ApprovalDecider> {
        if self.Hook.is_some() || self.OperatorOnly() {
            return None;
        }
        Covering(Rules, self.Call, self.Preview).map(|View| ApprovalDecider {
            Actor: None,
            Answers: None,
            Reason: None,
            Kind: "PermissionRule".into(),
            SetBy: View.CreatedBy.clone(),
            SetAtUnixMs: View.CreatedAtUnixMs,
            Rule: Some(View.Rule.clone()),
        })
    }
}

fn RuleView(Row: &SqliteRow) -> Result<PermissionRuleView> {
    Ok(PermissionRuleView {
        Id: Row.get("Id"),
        Rule: Decode(Row.get("Rule"))?,
        WorkspaceId: Row.get("WorkspaceId"),
        SessionId: Row.get("SessionId"),
        CreatedBy: Row.get("CreatedBy"),
        CreatedAtUnixMs: Row.get::<i64, _>("CreatedAt") as u64,
    })
}

/// The rules in force for a Session.
pub(crate) async fn RulesTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<Vec<PermissionRuleView>> {
    sqlx::query("SELECT r.* FROM PermissionRules r JOIN Sessions s ON s.WorkspaceId=r.WorkspaceId WHERE s.Id=?1 AND (r.SessionId=?1 OR (r.SessionId IS NULL AND NOT EXISTS (SELECT 1 FROM SandboxSessions WHERE SessionId=?1))) ORDER BY r.rowid")
        .bind(Session)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?
        .iter()
        .map(RuleView)
        .collect()
}

/// Stores a rule, or returns the one that already says the same.
async fn AddTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Rule: &PermissionRule,
    Workspace: &str,
    Session: Option<&str>,
    CreatedBy: &str,
) -> Result<PermissionRuleView> {
    ArmillaryServerPorts::PermissionRules::Validate(Rule)?;
    let Body = Encode(Rule)?;
    if let Some(Row) = sqlx::query(
        "SELECT * FROM PermissionRules WHERE WorkspaceId=? AND SessionId IS ? AND Rule=?",
    )
    .bind(Workspace)
    .bind(Session)
    .bind(&Body)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?
    {
        return RuleView(&Row);
    }
    let Kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM PermissionRules WHERE WorkspaceId=?")
        .bind(Workspace)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
    if Kept >= WorkspaceRules {
        return Err(Fault::New(
            "PermissionRule.Limit",
            format!("A Workspace keeps at most {WorkspaceRules} permission rules"),
        ));
    }
    let View = PermissionRuleView {
        Id: Id(),
        Rule: Rule.clone(),
        WorkspaceId: Workspace.into(),
        SessionId: Session.map(str::to_owned),
        CreatedBy: CreatedBy.into(),
        CreatedAtUnixMs: ApprovalModes::NowMs()? as u64,
    };
    sqlx::query("INSERT INTO PermissionRules(Id,WorkspaceId,SessionId,Rule,CreatedBy,CreatedAt) VALUES(?,?,?,?,?,?)")
        .bind(&View.Id)
        .bind(Workspace)
        .bind(Session)
        .bind(Body)
        .bind(CreatedBy)
        .bind(View.CreatedAtUnixMs as i64)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(View)
}

/// Stores the rules an approved request suggested and approves the
/// Session's other pending requests they cover.
pub(crate) async fn GrantTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Suggestion: Option<Vec<PermissionRule>>,
    Grant: &RuleGrant<'_>,
) -> Result<()> {
    let Workspace: String = sqlx::query_scalar("SELECT WorkspaceId FROM Sessions WHERE Id=?")
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
    let Only = (Grant.Scope == "Session").then_some(Session);
    if Only.is_none()
        && crate::SandboxSessions::Current(Transaction, Session)
            .await?
            .is_some()
    {
        return Err(Fault::New(
            "PermissionRule.Unavailable",
            "Sandbox approvals are limited to their session",
        ));
    }
    let Rules = Suggestion.ok_or_else(|| {
        Fault::New(
            "PermissionRule.Unavailable",
            "No permission rule would cover this request",
        )
    })?;
    for Rule in &Rules {
        AddTransaction(Transaction, Rule, &Workspace, Only, Grant.CreatedBy).await?;
    }
    let Rules = RulesTransaction(Transaction, Session).await?;
    ApprovalModes::ApprovePending(Transaction, Session, &|Request| Request.Decider(&Rules)).await
}

impl Store {
    pub async fn PermissionRules(&self) -> Result<Vec<PermissionRuleView>> {
        sqlx::query("SELECT * FROM PermissionRules ORDER BY rowid")
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?
            .iter()
            .map(RuleView)
            .collect()
    }
    pub async fn AddPermissionRule(
        &self,
        Rule: &PermissionRule,
        Workspace: &str,
        Session: Option<&str>,
        CreatedBy: &str,
    ) -> Result<PermissionRuleView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let View = AddTransaction(&mut Transaction, Rule, Workspace, Session, CreatedBy).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(View)
    }
    pub async fn RemovePermissionRule(&self, Rule: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("DELETE FROM PermissionRules WHERE Id=?")
            .bind(Rule)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
