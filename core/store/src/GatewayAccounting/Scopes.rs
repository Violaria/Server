//! Required quota scopes derive from the accepted execution, never the caller's estimates.
use super::*;
use std::collections::BTreeMap;

fn Applies(
    Scope: &GatewayQuotaScope,
    Intent: &GatewayCallIntent,
    Workspace: Option<&str>,
    Principal: Option<&str>,
) -> bool {
    match Scope {
        GatewayQuotaScope::Host(_) => true,
        GatewayQuotaScope::Consumer(Scope) => Scope.Consumer == Intent.Consumer,
        GatewayQuotaScope::Workspace(Scope) => Workspace == Some(Scope.WorkspaceId.as_str()),
        GatewayQuotaScope::Space(Scope) => {
            matches!(&Intent.Owner, GatewayCallOwner::SpaceJob(Owner)
            if Owner.Authority == Scope.Authority && Owner.SpaceId == Scope.SpaceId)
        }
        GatewayQuotaScope::Principal(Scope) => Principal == Some(Scope.PrincipalId.as_str()),
    }
}
pub(super) async fn Required(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Decision: &GatewayRouteDecision,
) -> Result<Vec<GatewayQuotaGroup>> {
    let Principal: Option<String> =
        sqlx::query_scalar("SELECT AccountingPrincipal FROM GatewayCalls WHERE Id=?")
            .bind(&Call.Spec.Intent.CallId)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    let mut Result = BTreeMap::new();
    let mut Cursor = String::new();
    loop {
        let Rows:Vec<(String,String)>=sqlx::query_as("SELECT h.Id,v.Body FROM GatewayConfigHeads h JOIN GatewayConfigVersions v USING(Kind,Id,Revision) WHERE h.Kind=? AND h.Id>? ORDER BY h.Id LIMIT 200")
            .bind(Kinds::Quotas).bind(&Cursor).fetch_all(&mut **Transaction).await.map_err(Database)?;
        if Rows.is_empty() {
            break;
        }
        for (Id, Body) in Rows {
            Cursor = Id;
            let GatewayConfiguration::Quotas(Value) = Decode(&Body)? else {
                return Err(Invalid("Expected quota group"));
            };
            if Value.Value.Scope.as_ref().is_some_and(|Scope| {
                Applies(
                    Scope,
                    &Call.Spec.Intent,
                    Call.WorkspaceId.as_deref(),
                    Principal.as_deref(),
                )
            }) {
                Result.insert(Value.Value.Id.clone(), Value.Value);
            }
        }
    }
    if let Some(Policy) = &Decision.InstancePolicy {
        let GatewayConfiguration::InstancePolicies(Value) =
            Gateway::Latest(Transaction, Kinds::InstancePolicies, &Policy.Id).await?
        else {
            return Err(Invalid("Expected instance policy"));
        };
        if let Some(Reference) = Value.Value.QuotaGroup {
            let GatewayConfiguration::Quotas(Value) =
                Gateway::Latest(Transaction, Kinds::Quotas, &Reference.Id).await?
            else {
                return Err(Invalid("Expected quota group"));
            };
            Result.insert(Value.Value.Id.clone(), Value.Value);
        }
    }
    if Result.len() > 64 {
        return Err(Invalid("Too many required quota groups"));
    }
    Ok(Result.into_values().collect())
}

/// A newly imposed scope cannot erase calls that predate its publication. Require
/// explicit reconciliation when facts for that scope were never collected.
pub(super) async fn CheckHistory(
    Transaction: &mut Transaction<'_, Sqlite>,
    Group: &GatewayQuotaGroup,
    Start: u64,
    End: u64,
    Exclude: Option<&str>,
) -> Result<()> {
    let Some(Scope) = &Group.Scope else {
        return Ok(());
    };
    let mut Cursor = 0_i64;
    loop {
        let Rows=sqlx::query("SELECT a.Sequence,c.AccountingPrincipal,json_extract(c.Body,'$.Spec.Intent') AS Intent,json_extract(c.Body,'$.WorkspaceId') AS Workspace FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE a.Sequence>? AND (? IS NULL OR a.Id!=?) AND NOT EXISTS(SELECT 1 FROM GatewayScopes s WHERE s.AttemptId=a.Id AND s.GroupId=?) AND NOT(a.State='Cancelled' AND json_extract(a.Body,'$.DispatchEvidence')='NotSent') AND ((coalesce(json_extract(a.Body,'$.DispatchedAtUnixMs'),a.CreatedMs)>=? AND coalesce(json_extract(a.Body,'$.DispatchedAtUnixMs'),a.CreatedMs)<?) OR a.State IN ('Prepared','Dispatched','Streaming','Uncertain') OR json_extract(a.Body,'$.DispatchEvidence')='MayHaveExecuted') ORDER BY a.Sequence LIMIT 200")
            .bind(Cursor).bind(Exclude).bind(Exclude).bind(&Group.Id).bind(Start as i64).bind(End as i64).fetch_all(&mut **Transaction).await.map_err(Database)?;
        if Rows.is_empty() {
            return Ok(());
        }
        for Row in Rows {
            Cursor = Row.get("Sequence");
            let Intent: GatewayCallIntent = Decode(Row.get("Intent"))?;
            let Workspace: Option<String> = Row.get("Workspace");
            if Applies(
                Scope,
                &Intent,
                Workspace.as_deref(),
                Row.get("AccountingPrincipal"),
            ) {
                return Err(Fault::New(
                    "Gateway.QuotaHistoryMissing",
                    "Scoped quota lacks accounting evidence for existing calls",
                ));
            }
        }
    }
}
