//! Model calls: durable resources of the principal that made them. A call is
//! accepted with its chosen candidate, runs once, and records its terminal
//! outcome; every state change appends a status event.
use super::*;
use sqlx::Row;

/// The terminal outcome a worker records for a call.
pub struct ModelCallSettlement {
    pub Status: ModelCallStatus,
    pub Output: Option<ModelCallMessage>,
    pub StopReason: Option<String>,
    pub Usage: Option<GatewayUsage>,
    pub Cost: Option<GatewayCost>,
    pub Error: Option<ErrorInfo>,
    /// The complete reply, with its native response, for continuation.
    pub Reply: Option<Message>,
}

/// One completed call of a continuation chain.
#[derive(Debug)]
pub struct CallTurn {
    pub Id: String,
    pub Request: ModelCallRequest,
    pub Reply: Message,
    pub Target: ModelCallTarget,
}

/// What a worker needs to run an accepted call.
pub struct AcceptedModelCall {
    pub PrincipalId: String,
    pub Request: ModelCallRequest,
    pub Target: ModelCallTarget,
    pub Status: ModelCallStatus,
}

const CallColumns: &str =
    "Id,Status,Target,AfterCallId,Output,StopReason,Usage,Cost,Error,CreatedAt,UpdatedAt";

fn CallRow(Row: &SqliteRow) -> Result<ModelCall> {
    let Optional = |Column: &str| Row.get::<Option<String>, _>(Column);
    Ok(ModelCall {
        Id: Row.get("Id"),
        Status: Decode(&Encode(&Row.get::<String, _>("Status"))?)?,
        Model: Decode(Row.get("Target"))?,
        After: Row.get("AfterCallId"),
        Output: Optional("Output").map(|Text| Decode(&Text)).transpose()?,
        StopReason: Row.get("StopReason"),
        Usage: Optional("Usage").map(|Text| Decode(&Text)).transpose()?,
        Cost: Optional("Cost").map(|Text| Decode(&Text)).transpose()?,
        Error: Optional("Error").map(|Text| Decode(&Text)).transpose()?,
        CreatedAt: Row.get("CreatedAt"),
        UpdatedAt: Row.get("UpdatedAt"),
    })
}

fn Terminal(Status: &ModelCallStatus) -> bool {
    matches!(
        Status,
        ModelCallStatus::Completed
            | ModelCallStatus::Failed
            | ModelCallStatus::Cancelled
            | ModelCallStatus::Unknown
    )
}

fn EventKind(Status: &ModelCallStatus) -> &'static str {
    match Status {
        ModelCallStatus::Queued | ModelCallStatus::Running => "Call.Accepted",
        ModelCallStatus::Completed => "Call.Completed",
        ModelCallStatus::Failed => "Call.Failed",
        ModelCallStatus::Cancelled => "Call.Cancelled",
        ModelCallStatus::Unknown => "Call.Unknown",
    }
}

async fn AppendEvent(Transaction: &mut Transaction<'_, Sqlite>, Call: &ModelCall) -> Result<()> {
    let Sequence: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(Sequence),0)+1 FROM ModelCallEvents WHERE CallId=?",
    )
    .bind(&Call.Id)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    let Event = ModelCallEvent {
        Sequence: Sequence.to_string(),
        Kind: EventKind(&Call.Status).into(),
        Call: Some(Call.clone()),
        Delta: None,
    };
    sqlx::query("INSERT INTO ModelCallEvents(CallId,Sequence,Kind,Payload) VALUES(?,?,?,?)")
        .bind(&Call.Id)
        .bind(Sequence)
        .bind(&Event.Kind)
        .bind(Encode(&Event)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}

async fn LoadCall(Transaction: &mut Transaction<'_, Sqlite>, Id: &str) -> Result<ModelCall> {
    let Row = sqlx::query(&format!("SELECT {CallColumns} FROM ModelCalls WHERE Id=?"))
        .bind(Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(NotFound)?;
    CallRow(&Row)
}

fn NotFound() -> Fault {
    Fault::New("Call.NotFound", "Model call does not exist")
}

impl Store {
    /// The call a principal accepted under an idempotency key, if any. A
    /// different request under the same key is a conflict.
    pub async fn ModelCallByKey(
        &self,
        Principal: &str,
        Key: &str,
        Request: &ModelCallRequest,
        Model: &str,
    ) -> Result<Option<ModelCall>> {
        crate::RequireIdempotencyKey(Key)?;
        let Hash = Digest(Encode(&json!([Model, Request]))?.as_bytes());
        let Some(Row) = sqlx::query(&format!(
            "SELECT {CallColumns},RequestHash FROM ModelCalls WHERE PrincipalId=? AND IdemKey=?"
        ))
        .bind(Principal)
        .bind(Key)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        else {
            return Ok(None);
        };
        if Row.get::<String, _>("RequestHash") != Hash {
            return Err(Fault::New(
                "Idempotency.Conflict",
                "Idempotency key was used with a different request",
            ));
        }
        CallRow(&Row).map(Some)
    }
    /// Records a new queued call with its chosen candidate. A concurrent
    /// acceptance under the same key returns the call accepted first.
    pub async fn AcceptModelCall(
        &self,
        Id: &str,
        Caller: &ArmillaryServerPorts::Principals::Caller,
        Key: &str,
        Model: &str,
        Request: &ModelCallRequest,
        Target: &ModelCallTarget,
    ) -> Result<(ModelCall, bool)> {
        let Principal = Caller.Owner();
        crate::RequireIdempotencyKey(Key)?;
        ArmillaryProtocol::ValidateDocument("ModelCallRequest", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let Hash = Digest(Encode(&json!([Model, Request]))?.as_bytes());
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        if let Some(Existing) =
            sqlx::query("SELECT Id,RequestHash FROM ModelCalls WHERE PrincipalId=? AND IdemKey=?")
                .bind(Principal)
                .bind(Key)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
        {
            if Existing.get::<&str, _>("RequestHash") != Hash {
                return Err(Fault::New(
                    "Idempotency.Conflict",
                    "Idempotency key was used with a different request",
                ));
            }
            return Ok((LoadCall(&mut Transaction, Existing.get("Id")).await?, false));
        }
        sqlx::query("INSERT INTO ModelCalls(Id,PrincipalId,IdemKey,RequestHash,Model,Request,Status,Target,AfterCallId,Authority,AdmittedAccess) VALUES(?,?,?,?,?,?,'Queued',?,?,?,?)")
            .bind(Id)
            .bind(Principal)
            .bind(Key)
            .bind(Hash)
            .bind(Model)
            .bind(Encode(Request)?)
            .bind(Encode(Target)?)
            .bind(&Request.After)
            .bind(Encode(&Caller.Actor())?)
            .bind(Caller.Access().map(Encode).transpose()?)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Call = LoadCall(&mut Transaction, Id).await?;
        AppendEvent(&mut Transaction, &Call).await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok((Call, true))
    }
    /// One call of a principal; another principal's call reads as absent.
    pub async fn ModelCall(&self, Principal: &str, Id: &str) -> Result<ModelCall> {
        let Row = sqlx::query(&format!(
            "SELECT {CallColumns} FROM ModelCalls WHERE Id=? AND PrincipalId=?"
        ))
        .bind(Id)
        .bind(Principal)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .ok_or_else(NotFound)?;
        CallRow(&Row)
    }
    /// A principal's calls, newest first, after the cursor of a previous page.
    pub async fn ModelCalls(
        &self,
        Principal: &str,
        After: Option<&str>,
        Limit: u64,
    ) -> Result<ModelCallPage> {
        self.GrantedModelCalls(Principal, After, Limit, None).await
    }
    pub async fn GrantedModelCalls(
        &self,
        Principal: &str,
        After: Option<&str>,
        Limit: u64,
        Models: Option<&[String]>,
    ) -> Result<ModelCallPage> {
        let Models = Models.map(|Ids| Encode(&Ids)).transpose()?;
        let Limit = Limit.clamp(1, ArmillaryProtocol::LimitListPage);
        let Cursor: Option<i64> = match After {
            Some(After) => Some(
                sqlx::query_scalar("SELECT rowid FROM ModelCalls WHERE Id=?1 AND PrincipalId=?2 AND (?3 IS NULL OR json_extract(Target,'$.Route.Id') IN (SELECT value FROM json_each(?3)))")
                    .bind(After)
                    .bind(Principal).bind(&Models)
                    .fetch_optional(&self.Pool)
                    .await
                    .map_err(Database)?
                    .ok_or_else(NotFound)?,
            ),
            None => None,
        };
        let Rows = sqlx::query(&format!(
            "SELECT {CallColumns} FROM ModelCalls WHERE PrincipalId=?1 AND (?2 IS NULL OR rowid<?2) AND (?4 IS NULL OR json_extract(Target,'$.Route.Id') IN (SELECT value FROM json_each(?4))) ORDER BY rowid DESC LIMIT ?3"
        ))
        .bind(Principal)
        .bind(Cursor)
        .bind(i64::try_from(Limit + 1).map_err(Database)?).bind(&Models)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let mut Items = Rows.iter().map(CallRow).collect::<Result<Vec<_>>>()?;
        let More = Items.len() as u64 > Limit;
        Items.truncate(Limit as usize);
        let Next = match More {
            true => Items.last().map(|Call| Call.Id.clone()),
            false => None,
        };
        Ok(ModelCallPage { Items, Next })
    }
    /// What a worker runs for an accepted call.
    pub async fn AcceptedModelCall(&self, Id: &str) -> Result<AcceptedModelCall> {
        let Row =
            sqlx::query("SELECT PrincipalId,Request,Target,Status FROM ModelCalls WHERE Id=?")
                .bind(Id)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?
                .ok_or_else(NotFound)?;
        Ok(AcceptedModelCall {
            PrincipalId: Row.get("PrincipalId"),
            Request: Decode(Row.get("Request"))?,
            Target: Decode(Row.get("Target"))?,
            Status: Decode(&Encode(&Row.get::<String, _>("Status"))?)?,
        })
    }
    /// Keep the original request hash for idempotent retries, but continue
    /// the conversation from the call-owned images instead of fetching again.
    pub async fn SaveCallImages(&self, Id: &str, Request: &ModelCallRequest) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Changed =
            sqlx::query("UPDATE ModelCalls SET Request=? WHERE Id=? AND Status='Running'")
                .bind(Encode(Request)?)
                .bind(Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Changed.rows_affected() != 1 {
            return Err(Fault::New(
                "Call.InvalidTransition",
                "Call is no longer running",
            ));
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Calls left queued or running when the Host stopped.
    pub async fn UnfinishedModelCalls(&self) -> Result<Vec<(String, ModelCallStatus)>> {
        let Rows = sqlx::query(
            "SELECT Id,Status FROM ModelCalls WHERE Status IN ('Queued','Running') ORDER BY rowid",
        )
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        Rows.iter()
            .map(|Row| {
                Ok((
                    Row.get("Id"),
                    Decode(&Encode(&Row.get::<String, _>("Status"))?)?,
                ))
            })
            .collect()
    }
    /// Moves a queued call to running; false when it was no longer queued.
    pub async fn StartModelCall(&self, Id: &str) -> Result<bool> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Changed = sqlx::query("UPDATE ModelCalls SET Status='Running',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND Status='Queued'")
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected()
            == 1;
        if Changed {
            let Call = LoadCall(&mut Transaction, Id).await?;
            AppendEvent(&mut Transaction, &Call).await?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok(Changed)
    }
    /// Records a call's terminal outcome once; a call already ended keeps it.
    pub async fn SettleModelCall(
        &self,
        Id: &str,
        Settlement: &ModelCallSettlement,
    ) -> Result<ModelCall> {
        if !Terminal(&Settlement.Status) {
            return Err(Fault::New(
                "Call.InvalidTransition",
                "A settlement must be terminal",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Current = LoadCall(&mut Transaction, Id).await?;
        if Terminal(&Current.Status) {
            drop(Transaction);
            return Ok(Current);
        }
        sqlx::query("UPDATE ModelCalls SET Status=?,Output=?,Reply=?,StopReason=?,Usage=?,Cost=?,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(Wire(&Settlement.Status)?)
            .bind(Settlement.Output.as_ref().map(Encode).transpose()?)
            .bind(Settlement.Reply.as_ref().map(Encode).transpose()?)
            .bind(&Settlement.StopReason)
            .bind(Settlement.Usage.as_ref().map(Encode).transpose()?)
            .bind(Settlement.Cost.as_ref().map(Encode).transpose()?)
            .bind(Settlement.Error.as_ref().map(Encode).transpose()?)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Call = LoadCall(&mut Transaction, Id).await?;
        AppendEvent(&mut Transaction, &Call).await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok(Call)
    }
    /// The completed calls a continuation of `id` replays, oldest first. Each
    /// belongs to `principal`, completed, and is within its retention; the
    /// chain is bounded.
    pub async fn ModelCallLineage(&self, Principal: &str, Id: &str) -> Result<Vec<CallTurn>> {
        let mut Turns = Vec::new();
        let mut Next = Some(Id.to_string());
        while let Some(Current) = Next {
            if Turns.len() as u64 >= ArmillaryProtocol::LimitModelCallChain {
                return Err(Fault::New(
                    "Call.ChainLimit",
                    "The continued calls exceed the continuation chain limit",
                ));
            }
            let Row = sqlx::query("SELECT Id,Request,Reply,Target,Status,AfterCallId,(julianday('now')-julianday(CreatedAt))*86400.0 AS Age FROM ModelCalls WHERE Id=? AND PrincipalId=?")
                .bind(&Current)
                .bind(Principal)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?
                .ok_or_else(NotFound)?;
            if Row.get::<f64, _>("Age") > ArmillaryProtocol::LimitModelCallRetentionSeconds as f64 {
                return Err(Fault::New(
                    "Call.Expired",
                    "The continued call is past its retention",
                ));
            }
            let Reply = Row.get::<Option<String>, _>("Reply");
            let (true, Some(Reply)) = (Row.get::<String, _>("Status") == "Completed", Reply) else {
                return Err(Fault::New(
                    "Call.NotCompleted",
                    "Only a completed call can be continued",
                ));
            };
            Next = Row.get("AfterCallId");
            Turns.push(CallTurn {
                Id: Row.get("Id"),
                Request: Decode(Row.get("Request"))?,
                Reply: Decode(&Reply)?,
                Target: Decode(Row.get("Target"))?,
            });
        }
        Turns.reverse();
        Ok(Turns)
    }
    /// A principal's call events after a sequence number, in order.
    pub async fn ModelCallEvents(
        &self,
        Principal: &str,
        Id: &str,
        After: u64,
    ) -> Result<Vec<ModelCallEvent>> {
        self.ModelCall(Principal, Id).await?;
        let Rows: Vec<String> = sqlx::query_scalar(
            "SELECT Payload FROM ModelCallEvents WHERE CallId=? AND Sequence>? ORDER BY Sequence",
        )
        .bind(Id)
        .bind(i64::try_from(After).map_err(Database)?)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        Rows.iter().map(|Text| Decode(Text)).collect()
    }
}
