//! Permission rules: the requests a Host approves when they are raised.
use super::*;
use armillaryCore::permissionRules::{covering, suggested};
use armillaryProtocol::{ApprovalDecider, PermissionRule, PermissionRuleView};

/// The most rules a Workspace keeps, with those of its Sessions.
const WORKSPACE_RULES: i64 = 256;

/// A decision that also stores the request's suggested rules.
pub struct RuleGrant<'a> {
    /// `session` or `workspace`.
    pub scope: &'a str,
    pub createdBy: &'a str,
}

/// What an approval request is about.
pub(crate) struct Request<'a> {
    pub call: &'a ToolCall,
    pub preview: Option<&'a ToolPreview>,
    pub hook: Option<&'a HookNotice>,
}
impl Request<'_> {
    /// The rules that would cover a request of this status.
    pub fn suggestion(&self, status: &str) -> Option<Vec<PermissionRule>> {
        if status != "pending"
            || self.hook.is_some()
            || armillaryCore::dialogue::personal(&self.call.name)
        {
            return None;
        }
        Some(suggested(self.call, self.preview)).filter(|rules| !rules.is_empty())
    }
    /// The decider when `rules` cover the request. A hook's request is for a
    /// person.
    pub fn decider(&self, rules: &[PermissionRuleView]) -> Option<ApprovalDecider> {
        if self.hook.is_some() || armillaryCore::dialogue::personal(&self.call.name) {
            return None;
        }
        covering(rules, self.call, self.preview).map(|view| ApprovalDecider {
            actor: None,
            answers: None,
            kind: "permissionRule".into(),
            setBy: view.createdBy.clone(),
            setAtUnixMs: view.createdAtUnixMs,
            rule: Some(view.rule.clone()),
        })
    }
}

fn ruleView(row: &SqliteRow) -> Result<PermissionRuleView> {
    Ok(PermissionRuleView {
        id: row.get("id"),
        rule: decode(row.get("rule"))?,
        workspaceId: row.get("workspaceId"),
        sessionId: row.get("sessionId"),
        createdBy: row.get("createdBy"),
        createdAtUnixMs: row.get::<i64, _>("createdAt") as u64,
    })
}

/// The rules in force for a Session.
pub(crate) async fn rulesTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<Vec<PermissionRuleView>> {
    sqlx::query("SELECT r.* FROM permissionRules r JOIN sessions s ON s.workspaceId=r.workspaceId WHERE s.id=?1 AND (r.sessionId IS NULL OR r.sessionId=?1) ORDER BY r.rowid")
        .bind(session)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?
        .iter()
        .map(ruleView)
        .collect()
}

/// Stores a rule, or returns the one that already says the same.
async fn addTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    rule: &PermissionRule,
    workspace: &str,
    session: Option<&str>,
    createdBy: &str,
) -> Result<PermissionRuleView> {
    armillaryCore::permissionRules::validate(rule)?;
    let body = encode(rule)?;
    if let Some(row) = sqlx::query(
        "SELECT * FROM permissionRules WHERE workspaceId=? AND sessionId IS ? AND rule=?",
    )
    .bind(workspace)
    .bind(session)
    .bind(&body)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?
    {
        return ruleView(&row);
    }
    let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM permissionRules WHERE workspaceId=?")
        .bind(workspace)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
    if kept >= WORKSPACE_RULES {
        return Err(Fault::new(
            "permissionRule.limit",
            format!("A Workspace keeps at most {WORKSPACE_RULES} permission rules"),
        ));
    }
    let view = PermissionRuleView {
        id: id(),
        rule: rule.clone(),
        workspaceId: workspace.into(),
        sessionId: session.map(str::to_owned),
        createdBy: createdBy.into(),
        createdAtUnixMs: approvalModes::nowMs()? as u64,
    };
    sqlx::query("INSERT INTO permissionRules(id,workspaceId,sessionId,rule,createdBy,createdAt) VALUES(?,?,?,?,?,?)")
        .bind(&view.id)
        .bind(workspace)
        .bind(session)
        .bind(body)
        .bind(createdBy)
        .bind(view.createdAtUnixMs as i64)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(view)
}

/// Stores the rules an approved request suggested and approves the
/// Session's other pending requests they cover.
pub(crate) async fn grantTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    suggestion: Option<Vec<PermissionRule>>,
    grant: &RuleGrant<'_>,
) -> Result<()> {
    let workspace: String = sqlx::query_scalar("SELECT workspaceId FROM sessions WHERE id=?")
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
    let only = (grant.scope == "session").then_some(session);
    let rules = suggestion.ok_or_else(|| {
        Fault::new(
            "permissionRule.unavailable",
            "No permission rule would cover this request",
        )
    })?;
    for rule in &rules {
        addTransaction(transaction, rule, &workspace, only, grant.createdBy).await?;
    }
    let rules = rulesTransaction(transaction, session).await?;
    approvalModes::approvePending(transaction, session, &|request| request.decider(&rules)).await
}

impl Store {
    pub async fn permissionRules(&self) -> Result<Vec<PermissionRuleView>> {
        sqlx::query("SELECT * FROM permissionRules ORDER BY rowid")
            .fetch_all(&self.pool)
            .await
            .map_err(database)?
            .iter()
            .map(ruleView)
            .collect()
    }
    pub async fn addPermissionRule(
        &self,
        rule: &PermissionRule,
        workspace: &str,
        session: Option<&str>,
        createdBy: &str,
    ) -> Result<PermissionRuleView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let view = addTransaction(&mut transaction, rule, workspace, session, createdBy).await?;
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }
    pub async fn removePermissionRule(&self, rule: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("DELETE FROM permissionRules WHERE id=?")
            .bind(rule)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
