//! Cleanup keeps cancelled execution closed and reconciles immutable evidence.
use super::*;
use armillaryCore::gateway::operations::{DEADLINE_ELAPSED, OWNER_CANCELLED, RemoteOperation};
pub(super) async fn authorize(
    store: &Store,
    id: &str,
    timestamp: u64,
) -> Result<Option<RemoteOperation>> {
    if timestamp > armillaryCore::limits::EXACT_INTEGER {
        return Err(invalid("Invalid cleanup time"));
    }
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let attempt = attemptTransaction(&mut transaction, id).await?;
    let accepted: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayResponses WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let accepted: Option<AcceptedResponse> = accepted.as_deref().map(decode).transpose()?;
    let accountingPending: bool =
        sqlx::query_scalar("SELECT accountingError IS NOT NULL FROM gatewayAttempts WHERE id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if let Some(response) = &accepted
        && (response.payload.get("remoteTermination").is_some() || accountingPending)
    {
        operationTerminal::reconcile(&mut transaction, &attempt, response).await?;
        let pending: bool = sqlx::query_scalar(
            "SELECT accountingError IS NOT NULL FROM gatewayAttempts WHERE id=?",
        )
        .bind(id)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        return if pending {
            Err(Fault::new(
                "gateway.accountingPending",
                "Remote receipt still requires cost reconciliation",
            ))
        } else {
            Ok(None)
        };
    }
    if matches!(
        attempt.state,
        GatewayAttemptState::Settled | GatewayAttemptState::Cancelled
    ) {
        transaction.rollback().await.map_err(database)?;
        return Ok(None);
    }
    let row = sqlx::query("SELECT o.body,c.deadlineMs FROM gatewayRemoteOperations o JOIN gatewayOperationContexts c ON c.attemptId=o.attemptId JOIN gatewayOperationRequests q ON q.attemptId=o.attemptId WHERE o.attemptId=?")
        .bind(id).fetch_optional(&mut **transaction).await.map_err(database)?;
    let Some(row) = row else {
        transaction.rollback().await.map_err(database)?;
        return Ok(None);
    };
    let mut remote: RemoteOperation = decode(row.get("body"))?;
    if remote.cancelReason.is_none() {
        let call = callTransaction(&mut transaction, &attempt.callId).await?;
        let reason =
            if operations::ownerCancelled(&mut transaction, &call.spec.intent.owner).await? {
                OWNER_CANCELLED
            } else if row.get::<i64, _>("deadlineMs") as u64 <= timestamp {
                DEADLINE_ELAPSED
            } else {
                transaction.rollback().await.map_err(database)?;
                return Ok(None);
            };
        remote.cancelReason = Some(reason.into());
        remote.updatedAtUnixMs = remote.updatedAtUnixMs.max(timestamp);
        sqlx::query("UPDATE gatewayRemoteOperations SET body=? WHERE attemptId=?")
            .bind(bounded(
                &remote,
                crate::limits::GATEWAY_REMOTE_OPERATION_BYTES,
            )?)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
    }
    // A successful response may have won the race before cancellation but not
    // reached its journal. Keep that receipt immutable; reconcile only its cost.
    if let Some(response) = accepted {
        operationTerminal::reconcile(&mut transaction, &attempt, &response).await?;
        let pending: bool = sqlx::query_scalar(
            "SELECT accountingError IS NOT NULL FROM gatewayAttempts WHERE id=?",
        )
        .bind(id)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        return if pending {
            Err(Fault::new(
                "gateway.accountingPending",
                "Remote receipt still requires cost reconciliation",
            ))
        } else {
            Ok(None)
        };
    }
    transaction.commit().await.map_err(database)?;
    Ok(Some(remote))
}
impl Store {
    /// Scan only unsettled remote liabilities; retry timing survives Host restart.
    pub async fn remoteCleanupPage(
        &self,
        after: u64,
        limit: u64,
        timestamp: u64,
    ) -> Result<Vec<(u64, String)>> {
        if after > armillaryCore::limits::EXACT_INTEGER
            || timestamp > armillaryCore::limits::EXACT_INTEGER
            || !(1..=100).contains(&limit)
        {
            return Err(invalid("Invalid cleanup page"));
        }
        let rows: Vec<(i64, String)> = sqlx::query_as("SELECT a.sequence,a.id FROM gatewayRemoteOperations o JOIN gatewayAttempts a ON a.id=o.attemptId JOIN gatewayOperationContexts c ON c.attemptId=a.id JOIN gatewayOperationRequests q ON q.attemptId=a.id LEFT JOIN gatewayOperationCleanup r ON r.attemptId=a.id WHERE a.sequence>? AND (a.state IN ('dispatched','streaming','uncertain') OR a.accountingError IS NOT NULL) AND (r.nextMs IS NULL OR r.nextMs<=?) ORDER BY a.sequence LIMIT ?")
            .bind(after as i64).bind(timestamp as i64).bind(limit as i64).fetch_all(&self.pool).await.map_err(database)?;
        Ok(rows
            .into_iter()
            .map(|(sequence, id)| (sequence as u64, id))
            .collect())
    }
    pub async fn recordRemoteCleanup(
        &self,
        id: &str,
        code: Option<&str>,
        retryAfter: Option<u64>,
        timestamp: u64,
    ) -> Result<()> {
        if timestamp > armillaryCore::limits::EXACT_INTEGER
            || code.is_some_and(|text| {
                text.is_empty()
                    || text.len() > 128
                    || !text.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'_' || byte == b'-'
                    })
            })
        {
            return Err(invalid("Invalid cleanup retry evidence"));
        }
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let mut attempt = attemptTransaction(&mut transaction, id).await?;
        if matches!(
            attempt.state,
            GatewayAttemptState::Settled | GatewayAttemptState::Cancelled
        ) && attempt.errorCode.as_deref() != Some("gateway.accountingPending")
        {
            transaction.rollback().await.map_err(database)?;
            return Ok(());
        }
        let prior: Option<i64> =
            sqlx::query_scalar("SELECT failures FROM gatewayOperationCleanup WHERE attemptId=?")
                .bind(id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        let failures = if code.is_some() {
            // The first failed cleanup finds no row and counts from zero.
            prior.unwrap_or(0).saturating_add(1).min(30)
        } else {
            0
        };
        let delay = (1000_u64 << failures.min(6))
            .min(60_000)
            // A provider that gives no retry hint is retried after the local backoff alone.
            .max(retryAfter.unwrap_or(0));
        let next = timestamp
            .saturating_add(delay)
            .min(armillaryCore::limits::EXACT_INTEGER);
        sqlx::query("INSERT INTO gatewayOperationCleanup(attemptId,nextMs,failures,lastCode) VALUES(?,?,?,?) ON CONFLICT(attemptId) DO UPDATE SET nextMs=excluded.nextMs,failures=excluded.failures,lastCode=excluded.lastCode")
            .bind(id).bind(next as i64).bind(failures).bind(code).execute(&mut **transaction).await.map_err(database)?;
        if code.is_some() && attempt.errorCode.as_deref() != Some("gateway.accountingPending") {
            attempt.errorCode = Some("model.cleanupPending".into());
            saveAttempt(&mut transaction, &attempt).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
