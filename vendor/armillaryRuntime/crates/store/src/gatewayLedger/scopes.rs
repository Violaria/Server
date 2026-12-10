//! Required quota scopes derive from the accepted execution, never the caller's estimates.
use super::*;
use std::collections::BTreeMap;

fn applies(scope: &GatewayQuotaScope, intent: &GatewayCallIntent, workspace: Option<&str>) -> bool {
    match scope {
        GatewayQuotaScope::Host(_) => true,
        GatewayQuotaScope::Consumer(scope) => scope.consumer == intent.consumer,
        GatewayQuotaScope::Workspace(scope) => workspace == Some(scope.workspaceId.as_str()),
        GatewayQuotaScope::Space(scope) => {
            matches!(&intent.owner, GatewayCallOwner::SpaceJob(owner)
            if owner.authority == scope.authority && owner.spaceId == scope.spaceId)
        }
        GatewayQuotaScope::Principal(scope) => {
            matches!(&intent.owner, GatewayCallOwner::Client(owner) if owner.principalId == scope.principalId)
        }
    }
}
pub(super) async fn required(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    decision: &GatewayRouteDecision,
) -> Result<Vec<GatewayQuotaGroup>> {
    let mut result = BTreeMap::new();
    let mut cursor = String::new();
    loop {
        let rows:Vec<(String,String)>=sqlx::query_as("SELECT h.id,v.body FROM gatewayConfigHeads h JOIN gatewayConfigVersions v USING(kind,id,revision) WHERE h.kind=? AND h.id>? ORDER BY h.id LIMIT 200")
            .bind(kinds::QUOTAS).bind(&cursor).fetch_all(&mut **transaction).await.map_err(database)?;
        if rows.is_empty() {
            break;
        }
        for (id, body) in rows {
            cursor = id;
            let GatewayConfiguration::Quotas(value) = decode(&body)? else {
                return Err(invalid("Expected quota group"));
            };
            if value
                .value
                .scope
                .as_ref()
                .is_some_and(|scope| applies(scope, &call.spec.intent, call.workspaceId.as_deref()))
            {
                result.insert(value.value.id.clone(), value.value);
            }
        }
    }
    if let Some(policy) = &decision.instancePolicy {
        let GatewayConfiguration::InstancePolicies(value) =
            gateway::latest(transaction, kinds::INSTANCE_POLICIES, &policy.id).await?
        else {
            return Err(invalid("Expected instance policy"));
        };
        if let Some(reference) = value.value.quotaGroup {
            let GatewayConfiguration::Quotas(value) =
                gateway::latest(transaction, kinds::QUOTAS, &reference.id).await?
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
        let rows=sqlx::query("SELECT a.sequence,json_extract(c.body,'$.spec.intent') AS intent,json_extract(c.body,'$.workspaceId') AS workspace FROM gatewayAttempts a JOIN gatewayCalls c ON c.id=a.callId WHERE a.sequence>? AND (? IS NULL OR a.id!=?) AND NOT EXISTS(SELECT 1 FROM gatewayScopes s WHERE s.attemptId=a.id AND s.groupId=?) AND NOT(a.state='cancelled' AND json_extract(a.body,'$.dispatchEvidence')='notSent') AND ((coalesce(json_extract(a.body,'$.dispatchedAtUnixMs'),a.createdMs)>=? AND coalesce(json_extract(a.body,'$.dispatchedAtUnixMs'),a.createdMs)<?) OR a.state IN ('prepared','dispatched','streaming','uncertain') OR json_extract(a.body,'$.dispatchEvidence')='mayHaveExecuted') ORDER BY a.sequence LIMIT 200")
            .bind(cursor).bind(exclude).bind(exclude).bind(&group.id).bind(start as i64).bind(end as i64).fetch_all(&mut **transaction).await.map_err(database)?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            cursor = row.get("sequence");
            let intent: GatewayCallIntent = decode(row.get("intent"))?;
            let workspace: Option<String> = row.get("workspace");
            if applies(scope, &intent, workspace.as_deref()) {
                return Err(Fault::new(
                    "gateway.quotaHistoryMissing",
                    "Scoped quota lacks accounting evidence for existing calls",
                ));
            }
        }
    }
}
