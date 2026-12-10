//! Cleanup keeps cancelled execution closed and reconciles immutable evidence.
use super::*;
use ArmillaryCore::Gateway::Operations::{DEADLINE_ELAPSED, OWNER_CANCELLED, RemoteOperation};
pub(super) async fn authorize(
    store: &Store,
    id: &str,
    timestamp: u64,
) -> Result<Option<RemoteOperation>> {
    if timestamp > ArmillaryCore::Limits::EXACT_INTEGER {
        return Err(invalid("Invalid cleanup time"));
    }
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let attempt = attemptTransaction(&mut transaction, id).await?;
    let accepted: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let accepted: Option<AcceptedResponse> = accepted.as_deref().map(decode).transpose()?;
    let accountingPending: bool =
        sqlx::query_scalar("SELECT AccountingError IS NOT NULL FROM GatewayAttempts WHERE Id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if let Some(response) = &accepted
        && (response.payload.get("remoteTermination").is_some() || accountingPending)
    {
        OperationTerminal::reconcile(&mut transaction, &attempt, response).await?;
        let pending: bool = sqlx::query_scalar(
            "SELECT AccountingError IS NOT NULL FROM GatewayAttempts WHERE Id=?",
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
    let row = sqlx::query("SELECT o.Body,c.DeadlineMs FROM GatewayRemoteOperations o JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId JOIN GatewayOperationRequests q ON q.AttemptId=o.AttemptId WHERE o.AttemptId=?")
        .bind(id).fetch_optional(&mut **transaction).await.map_err(database)?;
    let Some(row) = row else {
        transaction.rollback().await.map_err(database)?;
        return Ok(None);
    };
    let mut remote: RemoteOperation = decode(row.get("Body"))?;
    if remote.cancelReason.is_none() {
        let call = callTransaction(&mut transaction, &attempt.callId).await?;
        let reason =
            if Operations::ownerCancelled(&mut transaction, &call.spec.intent.owner).await? {
                OWNER_CANCELLED
            } else if row.get::<i64, _>("DeadlineMs") as u64 <= timestamp {
                DEADLINE_ELAPSED
            } else {
                transaction.rollback().await.map_err(database)?;
                return Ok(None);
            };
        remote.cancelReason = Some(reason.into());
        remote.updatedAtUnixMs = remote.updatedAtUnixMs.max(timestamp);
        sqlx::query("UPDATE GatewayRemoteOperations SET Body=? WHERE AttemptId=?")
            .bind(bounded(
                &remote,
                crate::Limits::GATEWAY_REMOTE_OPERATION_BYTES,
            )?)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
    }
    // A successful response may have won the race before cancellation but not
    // reached its journal. Keep that receipt immutable; reconcile only its cost.
    if let Some(response) = accepted {
        OperationTerminal::reconcile(&mut transaction, &attempt, &response).await?;
        let pending: bool = sqlx::query_scalar(
            "SELECT AccountingError IS NOT NULL FROM GatewayAttempts WHERE Id=?",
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
        if after > ArmillaryCore::Limits::EXACT_INTEGER
            || timestamp > ArmillaryCore::Limits::EXACT_INTEGER
            || !(1..=100).contains(&limit)
        {
            return Err(invalid("Invalid cleanup page"));
        }
        let rows: Vec<(i64, String)> = sqlx::query_as("SELECT a.Sequence,a.Id FROM GatewayRemoteOperations o JOIN GatewayAttempts a ON a.Id=o.AttemptId JOIN GatewayOperationContexts c ON c.AttemptId=a.Id JOIN GatewayOperationRequests q ON q.AttemptId=a.Id LEFT JOIN GatewayOperationCleanup r ON r.AttemptId=a.Id WHERE a.Sequence>? AND (a.State IN ('dispatched','streaming','uncertain') OR a.AccountingError IS NOT NULL) AND (r.NextMs IS NULL OR r.NextMs<=?) ORDER BY a.Sequence LIMIT ?")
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
        if timestamp > ArmillaryCore::Limits::EXACT_INTEGER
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
            sqlx::query_scalar("SELECT Failures FROM GatewayOperationCleanup WHERE AttemptId=?")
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
            .min(ArmillaryCore::Limits::EXACT_INTEGER);
        sqlx::query("INSERT INTO GatewayOperationCleanup(AttemptId,NextMs,Failures,LastCode) VALUES(?,?,?,?) ON CONFLICT(AttemptId) DO UPDATE SET NextMs=excluded.NextMs,Failures=excluded.Failures,LastCode=excluded.LastCode")
            .bind(id).bind(next as i64).bind(failures).bind(code).execute(&mut **transaction).await.map_err(database)?;
        if code.is_some() && attempt.errorCode.as_deref() != Some("gateway.accountingPending") {
            attempt.errorCode = Some("model.cleanupPending".into());
            saveAttempt(&mut transaction, &attempt).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
