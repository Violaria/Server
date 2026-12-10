//! Cursor advancement and native evidence are one immutable, bounded journal.
use super::*;
use armillaryCore::gateway::operations::{RemoteOperation, RemoteStreamFrame, validateProgress};
use armillaryProtocol::NativeStreamEvent;
const MAX_BYTES: usize = armillaryCore::limits::NATIVE_STREAM_BYTES;

pub(super) async fn checkpoint(
    store: &Store,
    id: &str,
    frame: &RemoteStreamFrame,
    timestamp: u64,
) -> Result<()> {
    validateProgress(&frame.operation)?;
    let cursor = frame
        .operation
        .cursor
        .as_deref()
        .filter(|cursor| !cursor.is_empty())
        .ok_or_else(|| invalid("A native frame requires its resumable cursor"))?;
    if frame.previousCursor.as_deref() == Some(cursor) {
        return Err(invalid("Native frame cursor did not advance"));
    }
    let body = bounded(frame, MAX_BYTES)?;
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let duplicate: Option<String> = sqlx::query_scalar(
        "SELECT body FROM gatewayOperationFrames WHERE attemptId=? AND cursor=?",
    )
    .bind(id)
    .bind(cursor)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    if let Some(prior) = duplicate {
        if prior != body {
            return Err(invalid("A saved native frame is immutable"));
        }
        transaction.rollback().await.map_err(database)?;
        return Ok(());
    }
    let prior: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayRemoteOperations WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let prior: Option<RemoteOperation> = prior.as_deref().map(decode).transpose()?;
    if prior
        .as_ref()
        .and_then(|prior| prior.operation.cursor.as_ref())
        != frame.previousCursor.as_ref()
    {
        return Err(invalid("Native frame does not extend the saved cursor"));
    }
    let (count, bytes): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*),COALESCE(SUM(bytes),0) FROM gatewayOperationFrames WHERE attemptId=?",
    )
    .bind(id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    if (count == 0 && frame.previousCursor.is_some())
        || count >= armillaryCore::limits::NATIVE_STREAM_EVENTS as i64
        || bytes as usize + body.len() > MAX_BYTES
    {
        return Err(invalid(
            "Native stream is missing its prefix or exceeds its bound",
        ));
    }
    operations::checkpointTransaction(&mut transaction, id, &frame.operation, timestamp, true)
        .await?;
    sqlx::query(
        "INSERT INTO gatewayOperationFrames(attemptId,ordinal,cursor,body,bytes) VALUES(?,?,?,?,?)",
    )
    .bind(id)
    .bind(count)
    .bind(cursor)
    .bind(&body)
    .bind(body.len() as i64)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}

pub(super) async fn load(
    store: &Store,
    id: &str,
    expected: &ModelOperationResult,
) -> Result<Vec<NativeStreamEvent>> {
    let mut transaction = store.pool.begin().await.map_err(database)?;
    let body: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayRemoteOperations WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(database)?;
    let operation: RemoteOperation =
        decode(&body.ok_or_else(|| invalid("Remote identity is not known"))?)?;
    if &operation.operation != expected {
        return Err(invalid("Native stream checkpoint changed before replay"));
    }
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT body FROM gatewayOperationFrames WHERE attemptId=? ORDER BY ordinal",
    )
    .bind(id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(database)?;
    let mut previous = None;
    let mut events = Vec::new();
    let mut bytes = 0;
    for body in rows {
        bytes += body.len();
        let frame: RemoteStreamFrame = decode(&body)?;
        if frame.previousCursor != previous
            || frame.operation.origin != expected.origin
            || frame.operation.remoteId != expected.remoteId
            || bytes > MAX_BYTES
            || events.len() >= armillaryCore::limits::NATIVE_STREAM_EVENTS
        {
            return Err(invalid("Native stream prefix is inconsistent"));
        }
        previous = frame.operation.cursor;
        events.push(frame.event);
    }
    if previous != expected.cursor {
        return Err(invalid("Native stream cursor has no corresponding frames"));
    }
    transaction.rollback().await.map_err(database)?;
    Ok(events)
}

pub(super) async fn initial(
    store: &Store,
    id: &str,
    value: &armillaryCore::gateway::operations::RemoteInitialResponse,
    timestamp: u64,
) -> Result<()> {
    validateProgress(&value.operation)?;
    if value.operation.cursor.is_some()
        || value.response.is_empty()
        || value.response.len() > MAX_BYTES
        || timestamp > armillaryCore::limits::EXACT_INTEGER
    {
        return Err(invalid("Invalid initial non-streaming response"));
    }
    let body = bounded(value, crate::limits::GATEWAY_RECORD_BYTES)?;
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    let prior: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayOperationInitial WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    if let Some(prior) = prior {
        if prior != body {
            return Err(invalid("Initial provider response is immutable"));
        }
        transaction.rollback().await.map_err(database)?;
        return Ok(());
    }
    let known: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM gatewayRemoteOperations WHERE attemptId=?)",
    )
    .bind(id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    if known {
        return Err(invalid(
            "A known remote identity cannot acquire an initial reply",
        ));
    }
    operations::checkpointTransaction(&mut transaction, id, &value.operation, timestamp, false)
        .await?;
    sqlx::query("INSERT INTO gatewayOperationInitial(attemptId,body) VALUES(?,?)")
        .bind(id)
        .bind(body)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}
pub(super) async fn loadInitial(
    store: &Store,
    id: &str,
    expected: &ModelOperationResult,
) -> Result<Option<String>> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayOperationInitial WHERE attemptId=?")
            .bind(id)
            .fetch_optional(&store.pool)
            .await
            .map_err(database)?;
    let Some(body) = body else { return Ok(None) };
    let initial: armillaryCore::gateway::operations::RemoteInitialResponse = decode(&body)?;
    if initial.operation.origin != expected.origin
        || initial.operation.remoteId != expected.remoteId
        || expected.cursor.is_some()
    {
        return Err(invalid("Initial reply belongs to another remote operation"));
    }
    Ok(Some(initial.response))
}
