//! Cursor advancement and native evidence are one immutable, bounded journal.
use super::*;
use ArmillaryProtocol::NativeStreamEvent;
use ArmillaryServerPorts::Gateway::Operations::{
    RemoteOperation, RemoteStreamFrame, ValidateProgress,
};
const MaxBytes: usize = ArmillaryServerPorts::Limits::NativeStreamBytes;

pub(super) async fn Checkpoint(
    Store: &Store,
    Id: &str,
    Frame: &RemoteStreamFrame,
    Timestamp: u64,
) -> Result<()> {
    ValidateProgress(&Frame.Operation)?;
    let Cursor = Frame
        .Operation
        .Cursor
        .as_deref()
        .filter(|Cursor| !Cursor.is_empty())
        .ok_or_else(|| Invalid("A native frame requires its resumable cursor"))?;
    if Frame.PreviousCursor.as_deref() == Some(Cursor) {
        return Err(Invalid("Native frame cursor did not advance"));
    }
    let Body = Bounded(Frame, MaxBytes)?;
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Duplicate: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM GatewayOperationFrames WHERE AttemptId=? AND Cursor=?",
    )
    .bind(Id)
    .bind(Cursor)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    if let Some(Prior) = Duplicate {
        if Prior != Body {
            return Err(Invalid("A saved native frame is immutable"));
        }
        Transaction.Rollback().await.map_err(Database)?;
        return Ok(());
    }
    let Prior: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayRemoteOperations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Prior: Option<RemoteOperation> = Prior.as_deref().map(Decode).transpose()?;
    if Prior
        .as_ref()
        .and_then(|Prior| Prior.Operation.Cursor.as_ref())
        != Frame.PreviousCursor.as_ref()
    {
        return Err(Invalid("Native frame does not extend the saved cursor"));
    }
    let (Count, Bytes): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*),COALESCE(SUM(Bytes),0) FROM GatewayOperationFrames WHERE AttemptId=?",
    )
    .bind(Id)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if (Count == 0 && Frame.PreviousCursor.is_some())
        || Count >= ArmillaryServerPorts::Limits::NativeStreamEvents as i64
        || Bytes as usize + Body.len() > MaxBytes
    {
        return Err(Invalid(
            "Native stream is missing its prefix or exceeds its bound",
        ));
    }
    Operations::CheckpointTransaction(&mut Transaction, Id, &Frame.Operation, Timestamp, true)
        .await?;
    sqlx::query(
        "INSERT INTO GatewayOperationFrames(AttemptId,Ordinal,Cursor,Body,Bytes) VALUES(?,?,?,?,?)",
    )
    .bind(Id)
    .bind(Count)
    .bind(Cursor)
    .bind(&Body)
    .bind(Body.len() as i64)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}

pub(super) async fn Load(
    Store: &Store,
    Id: &str,
    Expected: &ModelOperationResult,
) -> Result<Vec<NativeStreamEvent>> {
    let mut Transaction = Store.Pool.begin().await.map_err(Database)?;
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayRemoteOperations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut *Transaction)
            .await
            .map_err(Database)?;
    let Operation: RemoteOperation =
        Decode(&Body.ok_or_else(|| Invalid("Remote identity is not known"))?)?;
    if &Operation.Operation != Expected {
        return Err(Invalid("Native stream checkpoint changed before replay"));
    }
    let Rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM GatewayOperationFrames WHERE AttemptId=? ORDER BY Ordinal",
    )
    .bind(Id)
    .fetch_all(&mut *Transaction)
    .await
    .map_err(Database)?;
    let mut Previous = None;
    let mut Events = Vec::new();
    let mut Bytes = 0;
    for Body in Rows {
        Bytes += Body.len();
        let Frame: RemoteStreamFrame = Decode(&Body)?;
        if Frame.PreviousCursor != Previous
            || Frame.Operation.Origin != Expected.Origin
            || Frame.Operation.RemoteId != Expected.RemoteId
            || Bytes > MaxBytes
            || Events.len() >= ArmillaryServerPorts::Limits::NativeStreamEvents
        {
            return Err(Invalid("Native stream prefix is inconsistent"));
        }
        Previous = Frame.Operation.Cursor;
        Events.push(Frame.Event);
    }
    if Previous != Expected.Cursor {
        return Err(Invalid("Native stream cursor has no corresponding frames"));
    }
    Transaction.rollback().await.map_err(Database)?;
    Ok(Events)
}

pub(super) async fn Initial(
    Store: &Store,
    Id: &str,
    Value: &ArmillaryServerPorts::Gateway::Operations::RemoteInitialResponse,
    Timestamp: u64,
) -> Result<()> {
    ValidateProgress(&Value.Operation)?;
    if Value.Operation.Cursor.is_some()
        || Value.Response.is_empty()
        || Value.Response.len() > MaxBytes
        || Timestamp > ArmillaryServerPorts::Limits::ExactInteger
    {
        return Err(Invalid("Invalid initial non-streaming response"));
    }
    let Body = Bounded(Value, crate::Limits::GatewayRecordBytes)?;
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Prior: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayOperationInitial WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    if let Some(Prior) = Prior {
        if Prior != Body {
            return Err(Invalid("Initial provider response is immutable"));
        }
        Transaction.Rollback().await.map_err(Database)?;
        return Ok(());
    }
    let Known: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM GatewayRemoteOperations WHERE AttemptId=?)",
    )
    .bind(Id)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if Known {
        return Err(Invalid(
            "A known remote identity cannot acquire an initial reply",
        ));
    }
    Operations::CheckpointTransaction(&mut Transaction, Id, &Value.Operation, Timestamp, false)
        .await?;
    sqlx::query("INSERT INTO GatewayOperationInitial(AttemptId,Body) VALUES(?,?)")
        .bind(Id)
        .bind(Body)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
pub(super) async fn LoadInitial(
    Store: &Store,
    Id: &str,
    Expected: &ModelOperationResult,
) -> Result<Option<String>> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayOperationInitial WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&Store.Pool)
            .await
            .map_err(Database)?;
    let Some(Body) = Body else { return Ok(None) };
    let Initial: ArmillaryServerPorts::Gateway::Operations::RemoteInitialResponse = Decode(&Body)?;
    if Initial.Operation.Origin != Expected.Origin
        || Initial.Operation.RemoteId != Expected.RemoteId
        || Expected.Cursor.is_some()
    {
        return Err(Invalid("Initial reply belongs to another remote operation"));
    }
    Ok(Some(Initial.Response))
}
