//! Cleanup keeps cancelled execution closed and reconciles immutable evidence.
use super::*;
use ArmillaryServerPorts::Gateway::Operations::{
    DeadlineElapsed, OwnerCancelledReason, RemoteOperation,
};
pub(super) async fn Authorize(
    Store: &Store,
    Id: &str,
    Timestamp: u64,
) -> Result<Option<RemoteOperation>> {
    if Timestamp > ArmillaryServerPorts::Limits::ExactInteger {
        return Err(Invalid("Invalid cleanup time"));
    }
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Attempt = AttemptTransaction(&mut Transaction, Id).await?;
    let Accepted: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Accepted: Option<AcceptedResponse> = Accepted.as_deref().map(Decode).transpose()?;
    let AccountingPending: bool =
        sqlx::query_scalar("SELECT AccountingError IS NOT NULL FROM GatewayAttempts WHERE Id=?")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    if let Some(Response) = &Accepted
        && (Response.Payload.get("RemoteTermination").is_some() || AccountingPending)
    {
        OperationTerminal::Reconcile(&mut Transaction, &Attempt, Response).await?;
        let Pending: bool = sqlx::query_scalar(
            "SELECT AccountingError IS NOT NULL FROM GatewayAttempts WHERE Id=?",
        )
        .bind(Id)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        return if Pending {
            Err(Fault::New(
                "Gateway.AccountingPending",
                "Remote receipt still requires cost reconciliation",
            ))
        } else {
            Ok(None)
        };
    }
    if matches!(
        Attempt.State,
        GatewayAttemptState::Settled | GatewayAttemptState::Cancelled
    ) {
        Transaction.Rollback().await.map_err(Database)?;
        return Ok(None);
    }
    let Row = sqlx::query("SELECT o.Body,c.DeadlineMs FROM GatewayRemoteOperations o JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId JOIN GatewayOperationRequests q ON q.AttemptId=o.AttemptId WHERE o.AttemptId=?")
        .bind(Id).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    let Some(Row) = Row else {
        Transaction.Rollback().await.map_err(Database)?;
        return Ok(None);
    };
    let mut Remote: RemoteOperation = Decode(Row.get("Body"))?;
    if Remote.CancelReason.is_none() {
        let Call = CallTransaction(&mut Transaction, &Attempt.CallId).await?;
        let Reason =
            if Operations::OwnerCancelled(&mut Transaction, &Call.Spec.Intent.Owner).await? {
                OwnerCancelledReason
            } else if Row.get::<i64, _>("DeadlineMs") as u64 <= Timestamp {
                DeadlineElapsed
            } else {
                Transaction.Rollback().await.map_err(Database)?;
                return Ok(None);
            };
        Remote.CancelReason = Some(Reason.into());
        Remote.UpdatedAtUnixMs = Remote.UpdatedAtUnixMs.max(Timestamp);
        sqlx::query("UPDATE GatewayRemoteOperations SET Body=? WHERE AttemptId=?")
            .bind(Bounded(
                &Remote,
                crate::Limits::GatewayRemoteOperationBytes,
            )?)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
    }
    // A successful response may have won the race before cancellation but not
    // reached its journal. Keep that receipt immutable; reconcile only its cost.
    if let Some(Response) = Accepted {
        OperationTerminal::Reconcile(&mut Transaction, &Attempt, &Response).await?;
        let Pending: bool = sqlx::query_scalar(
            "SELECT AccountingError IS NOT NULL FROM GatewayAttempts WHERE Id=?",
        )
        .bind(Id)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        return if Pending {
            Err(Fault::New(
                "Gateway.AccountingPending",
                "Remote receipt still requires cost reconciliation",
            ))
        } else {
            Ok(None)
        };
    }
    Transaction.Commit().await.map_err(Database)?;
    Ok(Some(Remote))
}
impl Store {
    /// Scan only unsettled remote liabilities; retry timing survives Host restart.
    pub async fn RemoteCleanupPage(
        &self,
        After: u64,
        Limit: u64,
        Timestamp: u64,
    ) -> Result<Vec<(u64, String)>> {
        if After > ArmillaryServerPorts::Limits::ExactInteger
            || Timestamp > ArmillaryServerPorts::Limits::ExactInteger
            || !(1..=100).contains(&Limit)
        {
            return Err(Invalid("Invalid cleanup page"));
        }
        let Rows: Vec<(i64, String)> = sqlx::query_as("SELECT a.Sequence,a.Id FROM GatewayRemoteOperations o JOIN GatewayAttempts a ON a.Id=o.AttemptId JOIN GatewayOperationContexts c ON c.AttemptId=a.Id JOIN GatewayOperationRequests q ON q.AttemptId=a.Id LEFT JOIN GatewayOperationCleanup r ON r.AttemptId=a.Id WHERE a.Sequence>? AND (a.State IN ('Dispatched','Streaming','Uncertain') OR a.AccountingError IS NOT NULL) AND (r.NextMs IS NULL OR r.NextMs<=?) ORDER BY a.Sequence LIMIT ?")
            .bind(After as i64).bind(Timestamp as i64).bind(Limit as i64).fetch_all(&self.Pool).await.map_err(Database)?;
        Ok(Rows
            .into_iter()
            .map(|(Sequence, Id)| (Sequence as u64, Id))
            .collect())
    }
    pub async fn RecordRemoteCleanup(
        &self,
        Id: &str,
        Code: Option<&str>,
        RetryAfter: Option<u64>,
        Timestamp: u64,
    ) -> Result<()> {
        if Timestamp > ArmillaryServerPorts::Limits::ExactInteger
            || Code.is_some_and(|Text| {
                Text.is_empty()
                    || Text.len() > 128
                    || !Text.bytes().all(|Byte| {
                        Byte.is_ascii_alphanumeric() || Byte == b'.' || Byte == b'_' || Byte == b'-'
                    })
            })
        {
            return Err(Invalid("Invalid cleanup retry evidence"));
        }
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let mut Attempt = AttemptTransaction(&mut Transaction, Id).await?;
        if matches!(
            Attempt.State,
            GatewayAttemptState::Settled | GatewayAttemptState::Cancelled
        ) && Attempt.ErrorCode.as_deref() != Some("Gateway.AccountingPending")
        {
            Transaction.Rollback().await.map_err(Database)?;
            return Ok(());
        }
        let Prior: Option<i64> =
            sqlx::query_scalar("SELECT Failures FROM GatewayOperationCleanup WHERE AttemptId=?")
                .bind(Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Failures = if Code.is_some() {
            // The first failed cleanup finds no row and counts from zero.
            (match Prior {
                Some(Explicit) => Explicit,
                // A first attempt has no prior failures.
                None => 0,
            })
            .saturating_add(1)
            .min(30)
        } else {
            0
        };
        let Delay = (1000_u64 << Failures.min(6))
            .min(60_000)
            // A provider that gives no retry hint is retried after the local backoff alone.
            .max(match RetryAfter {
                Some(Explicit) => Explicit,
                // Without a retry deadline cleanup can proceed immediately.
                None => 0,
            });
        let Next = Timestamp
            .saturating_add(Delay)
            .min(ArmillaryServerPorts::Limits::ExactInteger);
        sqlx::query("INSERT INTO GatewayOperationCleanup(AttemptId,NextMs,Failures,LastCode) VALUES(?,?,?,?) ON CONFLICT(AttemptId) DO UPDATE SET NextMs=excluded.NextMs,Failures=excluded.Failures,LastCode=excluded.LastCode")
            .bind(Id).bind(Next as i64).bind(Failures).bind(Code).execute(&mut **Transaction).await.map_err(Database)?;
        if Code.is_some() && Attempt.ErrorCode.as_deref() != Some("Gateway.AccountingPending") {
            Attempt.ErrorCode = Some("Model.CleanupPending".into());
            SaveAttempt(&mut Transaction, &Attempt).await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
