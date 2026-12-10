//! Required quota scopes derive from the accepted execution, never the caller's estimates.
use super::*;
use std::collections::BTreeMap;

fn applies(
    scope: &GatewayQuotaScope,
    intent: &GatewayCallIntent,
    workspace: Option<&str>,
    principal: Option<&str>,
) -> bool {
    match scope {
        GatewayQuotaScope::Host(_) => true,
        GatewayQuotaScope::Consumer(scope) => scope.consumer == intent.consumer,
        GatewayQuotaScope::Workspace(scope) => workspace == Some(scope.workspaceId.as_str()),
        GatewayQuotaScope::Space(scope) => {
            matches!(&intent.owner, GatewayCallOwner::SpaceJob(owner)
            if owner.authority == scope.authority && owner.spaceId == scope.spaceId)
        }
        GatewayQuotaScope::Principal(scope) => principal == Some(scope.principalId.as_str()),
    }
}
pub(super) async fn required(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    decision: &GatewayRouteDecision,
) -> Result<Vec<GatewayQuotaGroup>> {
    let principal: Option<String> =
        sqlx::query_scalar("SELECT AccountingPrincipal FROM GatewayCalls WHERE Id=?")
            .bind(&call.spec.intent.callId)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    let mut result = BTreeMap::new();
    let mut cursor = String::new();
    loop {
        let rows:Vec<(String,String)>=sqlx::query_as("SELECT h.Id,v.Body FROM GatewayConfigHeads h JOIN GatewayConfigVersions v USING(Kind,Id,Revision) WHERE h.Kind=? AND h.Id>? ORDER BY h.Id LIMIT 200")
            .bind(Kinds::QUOTAS).bind(&cursor).fetch_all(&mut **transaction).await.map_err(database)?;
        if rows.is_empty() {
            break;
        }
        for (id, body) in rows {
            cursor = id;
            let GatewayConfiguration::Quotas(value) = decode(&body)? else {
                return Err(invalid("Expected quota group"));
            };
            if value.value.scope.as_ref().is_some_and(|scope| {
                applies(
                    scope,
                    &call.spec.intent,
                    call.workspaceId.as_deref(),
                    principal.as_deref(),
                )
            }) {
                result.insert(value.value.id.clone(), value.value);
            }
        }
    }
    if let Some(policy) = &decision.instancePolicy {
        let GatewayConfiguration::InstancePolicies(value) =
            Gateway::latest(transaction, Kinds::INSTANCE_POLICIES, &policy.id).await?
        else {
            return Err(invalid("Expected instance policy"));
        };
        if let Some(reference) = value.value.quotaGroup {
            let GatewayConfiguration::Quotas(value) =
                Gateway::latest(transaction, Kinds::QUOTAS, &reference.id).await?
            else {
                return Err(invalid("Expected quota group"));
            };
            result.insert(value.value.id.clone(), value.value);
        }
    }
    if result.len() > 64 {
        return Err(invalid("Too many required quota groups"));
    }
    Ok(result.into_values().collect())
}

/// A newly imposed scope cannot erase calls that predate its publication. Require
/// explicit reconciliation when facts for that scope were never collected.
pub(super) async fn checkHistory(
    transaction: &mut Transaction<'_, Sqlite>,
    group: &GatewayQuotaGroup,
    start: u64,
    end: u64,
    exclude: Option<&str>,
) -> Result<()> {
    let Some(scope) = &group.scope else {
        return Ok(());
    };
    let mut cursor = 0_i64;
    loop {
        let rows=sqlx::query("SELECT a.Sequence,c.AccountingPrincipal,json_extract(c.Body,'$.spec.intent') AS Intent,json_extract(c.Body,'$.workspaceId') AS Workspace FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE a.Sequence>? AND (? IS NULL OR a.Id!=?) AND NOT EXISTS(SELECT 1 FROM GatewayScopes s WHERE s.AttemptId=a.Id AND s.GroupId=?) AND NOT(a.State='cancelled' AND json_extract(a.Body,'$.dispatchEvidence')='notSent') AND ((coalesce(json_extract(a.Body,'$.dispatchedAtUnixMs'),a.CreatedMs)>=? AND coalesce(json_extract(a.Body,'$.dispatchedAtUnixMs'),a.CreatedMs)<?) OR a.State IN ('prepared','dispatched','streaming','uncertain') OR json_extract(a.Body,'$.dispatchEvidence')='mayHaveExecuted') ORDER BY a.Sequence LIMIT 200")
            .bind(cursor).bind(exclude).bind(exclude).bind(&group.id).bind(start as i64).bind(end as i64).fetch_all(&mut **transaction).await.map_err(database)?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            cursor = row.get("Sequence");
            let intent: GatewayCallIntent = decode(row.get("Intent"))?;
            let workspace: Option<String> = row.get("Workspace");
            if applies(
                scope,
                &intent,
                workspace.as_deref(),
                row.get("AccountingPrincipal"),
            ) {
                return Err(Fault::new(
                    "gateway.quotaHistoryMissing",
                    "Scoped quota lacks accounting evidence for existing calls",
                ));
            }
        }
    }
}
