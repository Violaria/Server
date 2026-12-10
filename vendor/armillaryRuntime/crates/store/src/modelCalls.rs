//! Model calls: durable resources of the principal that made them. A call is
//! accepted with its chosen candidate, runs once, and records its terminal
//! outcome; every state change appends a status event.
use super::*;
use sqlx::Row;

/// The terminal outcome a worker records for a call.
pub struct ModelCallSettlement {
    pub status: ModelCallStatus,
    pub output: Option<ModelCallMessage>,
    pub stopReason: Option<String>,
    pub usage: Option<GatewayUsage>,
    pub cost: Option<GatewayCost>,
    pub error: Option<ErrorInfo>,
    /// The complete reply, with its native response, for continuation.
    pub reply: Option<Message>,
}

/// One completed call of a continuation chain.
#[derive(Debug)]
pub struct CallTurn {
    pub id: String,
    pub request: ModelCallRequest,
    pub reply: Message,
    pub target: ModelCallTarget,
}

/// What a worker needs to run an accepted call.
pub struct AcceptedModelCall {
    pub principalId: String,
    pub request: ModelCallRequest,
    pub target: ModelCallTarget,
    pub status: ModelCallStatus,
}

const CALL_COLUMNS: &str =
    "id,status,target,afterCallId,output,stopReason,usage,cost,error,createdAt,updatedAt";

fn callRow(row: &SqliteRow) -> Result<ModelCall> {
    let optional = |column: &str| row.get::<Option<String>, _>(column);
    Ok(ModelCall {
        id: row.get("id"),
        status: decode(&encode(&row.get::<String, _>("status"))?)?,
        model: decode(row.get("target"))?,
        after: row.get("afterCallId"),
        output: optional("output").map(|text| decode(&text)).transpose()?,
        stopReason: row.get("stopReason"),
        usage: optional("usage").map(|text| decode(&text)).transpose()?,
        cost: optional("cost").map(|text| decode(&text)).transpose()?,
        error: optional("error").map(|text| decode(&text)).transpose()?,
        createdAt: row.get("createdAt"),
        updatedAt: row.get("updatedAt"),
    })
}

fn terminal(status: &ModelCallStatus) -> bool {
    matches!(
        status,
        ModelCallStatus::Completed
            | ModelCallStatus::Failed
            | ModelCallStatus::Cancelled
            | ModelCallStatus::Unknown
    )
}

fn eventKind(status: &ModelCallStatus) -> &'static str {
    match status {
        ModelCallStatus::Queued | ModelCallStatus::Running => "call.accepted",
        ModelCallStatus::Completed => "call.completed",
        ModelCallStatus::Failed => "call.failed",
        ModelCallStatus::Cancelled => "call.cancelled",
        ModelCallStatus::Unknown => "call.unknown",
    }
}

async fn appendEvent(transaction: &mut Transaction<'_, Sqlite>, call: &ModelCall) -> Result<()> {
    let sequence: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(sequence),0)+1 FROM modelCallEvents WHERE callId=?",
    )
    .bind(&call.id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    let event = ModelCallEvent {
        sequence: sequence.to_string(),
        kind: eventKind(&call.status).into(),
        call: Some(call.clone()),
        delta: None,
    };
    sqlx::query("INSERT INTO modelCallEvents(callId,sequence,kind,payload) VALUES(?,?,?,?)")
        .bind(&call.id)
        .bind(sequence)
        .bind(&event.kind)
        .bind(encode(&event)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}

async fn loadCall(transaction: &mut Transaction<'_, Sqlite>, id: &str) -> Result<ModelCall> {
    let row = sqlx::query(&format!("SELECT {CALL_COLUMNS} FROM modelCalls WHERE id=?"))
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(notFound)?;
    callRow(&row)
}

fn notFound() -> Fault {
    Fault::new("call.notFound", "Model call does not exist")
}

impl Store {
    /// The call a principal accepted under an idempotency key, if any. A
    /// different request under the same key is a conflict.
    pub async fn modelCallByKey(
        &self,
        principal: &str,
        key: &str,
        request: &ModelCallRequest,
        model: &str,
    ) -> Result<Option<ModelCall>> {
        crate::requireIdempotencyKey(key)?;
        let hash = digest(encode(&json!([model, request]))?.as_bytes());
        let Some(row) = sqlx::query(&format!(
            "SELECT {CALL_COLUMNS},requestHash FROM modelCalls WHERE principalId=? AND idemKey=?"
        ))
        .bind(principal)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        else {
            return Ok(None);
        };
        if row.get::<String, _>("requestHash") != hash {
            return Err(Fault::new(
                "idempotency.conflict",
                "Idempotency key was used with a different request",
            ));
        }
        callRow(&row).map(Some)
    }
    /// Records a new queued call with its chosen candidate. A concurrent
    /// acceptance under the same key returns the call accepted first.
    pub async fn acceptModelCall(
        &self,
        id: &str,
        caller: &armillaryCore::principals::Caller,
        key: &str,
        model: &str,
        request: &ModelCallRequest,
        target: &ModelCallTarget,
    ) -> Result<(ModelCall, bool)> {
        let principal = caller.owner();
        crate::requireIdempotencyKey(key)?;
        armillaryProtocol::validate("ModelCallRequest", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let hash = digest(encode(&json!([model, request]))?.as_bytes());
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        if let Some(existing) =
            sqlx::query("SELECT id,requestHash FROM modelCalls WHERE principalId=? AND idemKey=?")
                .bind(principal)
                .bind(key)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            if existing.get::<&str, _>("requestHash") != hash {
                return Err(Fault::new(
                    "idempotency.conflict",
                    "Idempotency key was used with a different request",
                ));
            }
            return Ok((loadCall(&mut transaction, existing.get("id")).await?, false));
        }
        sqlx::query("INSERT INTO modelCalls(id,principalId,idemKey,requestHash,model,request,status,target,afterCallId,authority,admittedAccess) VALUES(?,?,?,?,?,?,'queued',?,?,?,?)")
            .bind(id)
            .bind(principal)
            .bind(key)
            .bind(hash)
            .bind(model)
            .bind(encode(request)?)
            .bind(encode(target)?)
            .bind(&request.after)
            .bind(encode(&caller.actor())?)
            .bind(caller.access().map(encode).transpose()?)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let call = loadCall(&mut transaction, id).await?;
        appendEvent(&mut transaction, &call).await?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok((call, true))
    }
    /// One call of a principal; another principal's call reads as absent.
    pub async fn modelCall(&self, principal: &str, id: &str) -> Result<ModelCall> {
        let row = sqlx::query(&format!(
            "SELECT {CALL_COLUMNS} FROM modelCalls WHERE id=? AND principalId=?"
        ))
        .bind(id)
        .bind(principal)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        .ok_or_else(notFound)?;
        callRow(&row)
    }
    /// A principal's calls, newest first, after the cursor of a previous page.
    pub async fn modelCalls(
        &self,
        principal: &str,
        after: Option<&str>,
        limit: u64,
    ) -> Result<ModelCallPage> {
        let limit = limit.clamp(1, armillaryProtocol::LIMIT_LIST_PAGE);
        let cursor: Option<i64> = match after {
            Some(after) => Some(
                sqlx::query_scalar("SELECT rowid FROM modelCalls WHERE id=? AND principalId=?")
                    .bind(after)
                    .bind(principal)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(database)?
                    .ok_or_else(notFound)?,
            ),
            None => None,
        };
        let rows = sqlx::query(&format!(
            "SELECT {CALL_COLUMNS} FROM modelCalls WHERE principalId=?1 AND (?2 IS NULL OR rowid<?2) ORDER BY rowid DESC LIMIT ?3"
        ))
        .bind(principal)
        .bind(cursor)
        .bind(i64::try_from(limit + 1).map_err(database)?)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        let mut items = rows.iter().map(callRow).collect::<Result<Vec<_>>>()?;
        let more = items.len() as u64 > limit;
        items.truncate(limit as usize);
        let next = match more {
            true => items.last().map(|call| call.id.clone()),
            false => None,
        };
        Ok(ModelCallPage { items, next })
    }
    /// What a worker runs for an accepted call.
    pub async fn acceptedModelCall(&self, id: &str) -> Result<AcceptedModelCall> {
        let row =
            sqlx::query("SELECT principalId,request,target,status FROM modelCalls WHERE id=?")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?
                .ok_or_else(notFound)?;
        Ok(AcceptedModelCall {
            principalId: row.get("principalId"),
            request: decode(row.get("request"))?,
            target: decode(row.get("target"))?,
            status: decode(&encode(&row.get::<String, _>("status"))?)?,
        })
    }
    /// Calls left queued or running when the Host stopped.
    pub async fn unfinishedModelCalls(&self) -> Result<Vec<(String, ModelCallStatus)>> {
        let rows = sqlx::query(
            "SELECT id,status FROM modelCalls WHERE status IN ('queued','running') ORDER BY rowid",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        rows.iter()
            .map(|row| {
                Ok((
                    row.get("id"),
                    decode(&encode(&row.get::<String, _>("status"))?)?,
                ))
            })
            .collect()
    }
    /// Moves a queued call to running; false when it was no longer queued.
    pub async fn startModelCall(&self, id: &str) -> Result<bool> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let changed = sqlx::query("UPDATE modelCalls SET status='running',updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=? AND status='queued'")
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected()
            == 1;
        if changed {
            let call = loadCall(&mut transaction, id).await?;
            appendEvent(&mut transaction, &call).await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(changed)
    }
    /// Records a call's terminal outcome once; a call already ended keeps it.
    pub async fn settleModelCall(
        &self,
        id: &str,
        settlement: &ModelCallSettlement,
    ) -> Result<ModelCall> {
        if !terminal(&settlement.status) {
            return Err(Fault::new(
                "call.invalidTransition",
                "A settlement must be terminal",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let current = loadCall(&mut transaction, id).await?;
        if terminal(&current.status) {
            drop(transaction);
            return Ok(current);
        }
        sqlx::query("UPDATE modelCalls SET status=?,output=?,reply=?,stopReason=?,usage=?,cost=?,error=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
            .bind(wire(&settlement.status)?)
            .bind(settlement.output.as_ref().map(encode).transpose()?)
            .bind(settlement.reply.as_ref().map(encode).transpose()?)
            .bind(&settlement.stopReason)
            .bind(settlement.usage.as_ref().map(encode).transpose()?)
            .bind(settlement.cost.as_ref().map(encode).transpose()?)
            .bind(settlement.error.as_ref().map(encode).transpose()?)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let call = loadCall(&mut transaction, id).await?;
        appendEvent(&mut transaction, &call).await?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(call)
    }
    /// The completed calls a continuation of `id` replays, oldest first. Each
    /// belongs to `principal`, completed, and is within its retention; the
    /// chain is bounded.
    pub async fn modelCallLineage(&self, principal: &str, id: &str) -> Result<Vec<CallTurn>> {
        let mut turns = Vec::new();
        let mut next = Some(id.to_string());
        while let Some(current) = next {
            if turns.len() as u64 >= armillaryProtocol::LIMIT_MODEL_CALL_CHAIN {
                return Err(Fault::new(
                    "call.chainLimit",
                    "The continued calls exceed the continuation chain limit",
                ));
            }
            let row = sqlx::query("SELECT id,request,reply,target,status,afterCallId,(julianday('now')-julianday(createdAt))*86400.0 AS age FROM modelCalls WHERE id=? AND principalId=?")
                .bind(&current)
                .bind(principal)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?
                .ok_or_else(notFound)?;
            if row.get::<f64, _>("age")
                > armillaryProtocol::LIMIT_MODEL_CALL_RETENTION_SECONDS as f64
            {
                return Err(Fault::new(
                    "call.expired",
                    "The continued call is past its retention",
                ));
            }
            let reply = row.get::<Option<String>, _>("reply");
            let (true, Some(reply)) = (row.get::<String, _>("status") == "completed", reply) else {
                return Err(Fault::new(
                    "call.notCompleted",
                    "Only a completed call can be continued",
                ));
            };
            next = row.get("afterCallId");
            turns.push(CallTurn {
                id: row.get("id"),
                request: decode(row.get("request"))?,
                reply: decode(&reply)?,
                target: decode(row.get("target"))?,
            });
        }
        turns.reverse();
        Ok(turns)
    }
    /// A principal's call events after a sequence number, in order.
    pub async fn modelCallEvents(
        &self,
        principal: &str,
        id: &str,
        after: u64,
    ) -> Result<Vec<ModelCallEvent>> {
        self.modelCall(principal, id).await?;
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT payload FROM modelCallEvents WHERE callId=? AND sequence>? ORDER BY sequence",
        )
        .bind(id)
        .bind(i64::try_from(after).map_err(database)?)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        rows.iter().map(|text| decode(text)).collect()
    }
}
