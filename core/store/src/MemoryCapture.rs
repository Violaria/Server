use super::*;
use ArmillaryServerPorts::{MemoryArchiveAccess, MemoryCapture};

const MaxAttempts: i64 = 5;

#[derive(Clone, Debug)]
pub struct CaptureLease {
    pub Id: String,
    pub Epoch: u64,
}

async fn Bindings(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
) -> Result<(
    String,
    String,
    Vec<(MemoryArchiveDefinition, MemoryCollectionPolicy)>,
)> {
    let Row = sqlx::query("SELECT r.Snapshot,s.WorkspaceId,s.Anonymous FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND s.Id=?")
        .bind(Run).bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
    let Workspace: String = Row.get("WorkspaceId");
    // An anonymous Session's transcript is never captured.
    if Row.get::<bool, _>("Anonymous") {
        return Ok((Workspace, String::new(), Vec::new()));
    }
    let Snapshot: SessionSnapshot = Decode(Row.get("Snapshot"))?;
    MemoryCapture::ValidatePolicy(&Snapshot, Some(&Workspace), None)?;
    let mut Out = Vec::new();
    if let Some(Policy) = &Snapshot.Recipe.SourceMemory {
        for (Alias, Binding) in &Policy.Bindings {
            Out.push((
                Snapshot.MemoryArchives.as_ref().expect("validated")[Alias].clone(),
                Binding.Policy.clone(),
            ));
        }
    }
    Ok((Workspace, Snapshot.Recipe.Id, Out))
}

pub(super) async fn Enqueue(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
    Policy: &MemoryCollectionPolicy,
    Workspace: &str,
    Input: &MemorySourceWrite,
) -> Result<String> {
    let Key = Digest(Encode(&json!([Archive.Identity, Input.SourceId]))?.as_bytes());
    let Provenance = &Input.Provenance;
    let Message = (Provenance.Kind == MemorySourceKind::Message).then_some(&Provenance.RecordId);
    let Call = Provenance.CallId.as_ref();
    sqlx::query("INSERT INTO MemoryCaptures(Id,Authority,SpaceId,SourceId,WorkspaceId,Archive,Policy,Provenance,MessageId,BlockIndex,CallRunId,CallId,State) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'Pending') ON CONFLICT(Authority,SpaceId,SourceId) DO NOTHING")
        .bind(&Key).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId)
        .bind(&Input.SourceId).bind(Workspace).bind(Encode(Archive)?).bind(Encode(Policy)?)
        .bind(Encode(Provenance)?).bind(Message).bind(Provenance.BlockIndex.map(|Index| Index as i64))
        .bind(Call.and(Provenance.RunId.as_ref())).bind(Call)
        .execute(&mut **Transaction).await.map_err(Database)?;
    // The same text is one source; each collection of it adds its provenance.
    sqlx::query("INSERT INTO MemorySourceProvenances(Authority,SpaceId,SourceId,Provenance) VALUES(?,?,?,?) ON CONFLICT DO NOTHING")
        .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(&Input.SourceId)
        .bind(Encode(Provenance)?).execute(&mut **Transaction).await.map_err(Database)?;
    Ok(Key)
}

/// Enqueues the result of a call whose tool declares capture.
pub(super) async fn ToolTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
    Call: &ToolCall,
    Result: &ToolResult,
) -> Result<()> {
    let (Workspace, Agent, Bindings) = Bindings(Transaction, Session, Run).await?;
    for (Archive, Policy) in Bindings {
        let mut Input = MemoryCapture::ToolSource(Session, Run, Call, Result)?;
        Input.Provenance.Agent = Some(Agent.clone());
        Enqueue(Transaction, &Archive, &Policy, &Workspace, &Input).await?;
    }
    Ok(())
}

fn View(Row: &SqliteRow) -> Result<MemoryCaptureView> {
    Ok(MemoryCaptureView {
        Id: Row.get("Id"),
        Space: MemorySpaceIdentity {
            Authority: Row.get("Authority"),
            SpaceId: Row.get("SpaceId"),
        },
        SourceId: Row.get("SourceId"),
        Provenance: Decode(Row.get("Provenance"))?,
        State: Decode(&Encode(&Row.get::<String, _>("State"))?)?,
        Attempt: Row.get::<i64, _>("Attempt") as u64,
        LeaseEpoch: Row.get::<i64, _>("LeaseEpoch") as u64,
        NextAttemptAt: Row.get::<i64, _>("NextAttemptAt") as u64,
        Source: Row
            .get::<Option<String>, _>("Source")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        ErrorCode: Row.get("ErrorCode"),
    })
}

/// The original a capture pins, with the provenance the capture recorded.
async fn PinnedInput(
    Transaction: &mut Transaction<'_, Sqlite>,
    Row: &SqliteRow,
) -> Result<MemorySourceWrite> {
    if let Some(Input) = Row.get::<Option<String>, _>("ScopedInput") {
        let Input: MemorySourceWrite = Decode(&Input)?;
        if Input.Provenance.Execution.is_none() {
            return Err(MemoryArchiveAccess::Invalid(
                "Private capture lacks its execution identity",
            ));
        }
        return Ok(Input);
    }
    let Provenance: MemorySourceProvenance = Decode(Row.get("Provenance"))?;
    let Session = Provenance
        .SessionId
        .as_deref()
        .ok_or_else(|| MemoryArchiveAccess::Invalid("Capture has no source Session"))?;
    let Run = Provenance
        .RunId
        .as_deref()
        .ok_or_else(|| MemoryArchiveAccess::Invalid("Capture has no source Run"))?;
    if let Some(MessageId) = Row.get::<Option<String>, _>("MessageId") {
        let Body: String =
            sqlx::query_scalar("SELECT Body FROM Messages WHERE Id=? AND SessionId=? AND RunId=?")
                .bind(MessageId)
                .bind(Session)
                .bind(Run)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Message: Message = Decode(&Body)?;
        let Block = Provenance
            .BlockIndex
            .ok_or_else(|| MemoryArchiveAccess::Invalid("Pinned message has no block index"))?;
        let mut Input = MemoryCapture::MessageSource(Session, Run, &Message, Block as usize)
            .ok_or_else(|| {
                MemoryArchiveAccess::Invalid("Pinned message block is not visible text")
            })?;
        Input.Provenance.Agent = Provenance.Agent;
        return Ok(Input);
    }
    let CallId: String = Row.get("CallId");
    let Result = sqlx::query("SELECT c.Intent,c.Result FROM Calls c JOIN Runs r ON r.Id=c.RunId WHERE c.RunId=? AND c.CallId=? AND r.SessionId=?")
        .bind(Run).bind(CallId).bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
    let mut Input = MemoryCapture::ToolSource(
        Session,
        Run,
        &Decode(Result.get("Intent"))?,
        &Decode(Result.get::<String, _>("Result").as_str())?,
    )?;
    Input.Provenance.Agent = Provenance.Agent;
    Ok(Input)
}

impl Store {
    pub async fn CancelMemoryCapture(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
    ) -> Result<MemoryCaptureView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        super::MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Changed=sqlx::query("UPDATE MemoryCaptures SET State='Cancelled',LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode='Memory.CaptureCancelled',ScopedInput=NULL,MessageId=NULL,BlockIndex=NULL,CallRunId=NULL,CallId=NULL WHERE Id=? AND Authority=? AND SpaceId=? AND State IN ('Pending','Running','Failed') AND LeaseEpoch=?")
            .bind(Id).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(i64::try_from(Epoch).map_err(Database)?)
            .execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Fault::New(
                "Memory.CaptureConflict",
                "Capture changed or already committed",
            ));
        }
        let Row = sqlx::query("SELECT * FROM MemoryCaptures WHERE Id=?")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Result = View(&Row)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn MemoryCaptures(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
    ) -> Result<MemoryCaptureList> {
        MemoryArchiveAccess::Authorize(Archive, Workspace)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        super::MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Rows = sqlx::query("SELECT * FROM MemoryCaptures WHERE Authority=? AND SpaceId=? ORDER BY Sequence DESC LIMIT 100")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).fetch_all(&mut *Transaction).await.map_err(Database)?;
        Ok(MemoryCaptureList {
            Items: Rows.iter().map(View).collect::<Result<_>>()?,
        })
    }

    /// Claims work independently of Session lifecycle. Abandoned leases become
    /// available by deadline; reopening the Host never replays the source tool.
    pub async fn ClaimMemoryCapture(&self, Now: u64, LeaseMs: u64) -> Result<Option<CaptureLease>> {
        if !(crate::Limits::MemoryLeaseMinMs..=crate::Limits::MemoryLeaseMaxMs).contains(&LeaseMs)
            || Now > ArmillaryServerPorts::Limits::ExactTimestampMs
        {
            return Err(MemoryArchiveAccess::Invalid("Invalid capture lease bounds"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE MemoryCaptures SET State='Failed',ErrorCode='Memory.CaptureAttempts' WHERE State='Running' AND LeaseUntil<=? AND Attempt>=?")
            .bind(Now as i64).bind(MaxAttempts).execute(&mut **Transaction).await.map_err(Database)?;
        let Row = sqlx::query("SELECT Id,LeaseEpoch FROM MemoryCaptures WHERE Attempt<? AND ((State='Pending' AND NextAttemptAt<=?) OR (State='Running' AND LeaseUntil<=?)) ORDER BY Sequence LIMIT 1")
            .bind(MaxAttempts).bind(Now as i64).bind(Now as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        let Lease = if let Some(Row) = Row {
            let Lease = CaptureLease {
                Id: Row.get("Id"),
                Epoch: Row.get::<i64, _>("LeaseEpoch") as u64 + 1,
            };
            sqlx::query("UPDATE MemoryCaptures SET State='Running',Attempt=Attempt+1,LeaseEpoch=?,LeaseUntil=?,ErrorCode=NULL WHERE Id=?")
                .bind(Lease.Epoch as i64).bind((Now+LeaseMs) as i64).bind(&Lease.Id).execute(&mut **Transaction).await.map_err(Database)?;
            Some(Lease)
        } else {
            None
        };
        Transaction.Commit().await.map_err(Database)?;
        Ok(Lease)
    }

    pub async fn CompleteMemoryCapture(
        &self,
        Lease: &CaptureLease,
        Now: u64,
    ) -> Result<MemoryCaptureView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query("SELECT * FROM MemoryCaptures WHERE Id=? AND State='Running' AND LeaseEpoch=? AND LeaseUntil>?")
            .bind(&Lease.Id).bind(Lease.Epoch as i64).bind(i64::try_from(Now).map_err(Database)?)
            .fetch_optional(&mut **Transaction).await.map_err(Database)?
            .ok_or_else(||Fault::New("Memory.CaptureLease", "Capture lease is no longer current"))?;
        let Archive: MemoryArchiveDefinition = Decode(Row.get("Archive"))?;
        let Policy: MemoryCollectionPolicy = Decode(Row.get("Policy"))?;
        let Workspace: String = Row.get("WorkspaceId");
        Savepoint(&mut Transaction, "captureWrite").await?;
        let Result = async {
            let Input = PinnedInput(&mut Transaction, &Row).await?;
            if Input.SourceId != Row.get::<String, _>("SourceId")
                || Encode(&Input.Provenance)? != Row.get::<String, _>("Provenance")
            {
                return Err(MemoryArchiveAccess::Invalid(
                    "Pinned capture identity changed",
                ));
            }
            if Input.Content.len() as u64 > Policy.MaxRecordBytes {
                return Err(Fault::New(
                    "Memory.Quota",
                    "Capture exceeds the pinned record byte limit",
                ));
            }
            super::MemoryArchive::WriteTransaction(&mut Transaction, &Archive, &Workspace, &Input)
                .await
        }
        .await;
        match EndSavepoint(&mut Transaction, "captureWrite", Result).await? {
            Ok(Version) => {
                sqlx::query("UPDATE MemoryCaptures SET State='Captured',Source=?,ScopedInput=NULL,MessageId=NULL,BlockIndex=NULL,CallRunId=NULL,CallId=NULL,LeaseUntil=0 WHERE Id=?")
                    .bind(Encode(&Version.Source)?).bind(&Lease.Id).execute(&mut **Transaction).await.map_err(Database)?;
            }
            Err(Error) => {
                let Attempt = Row.get::<i64, _>("Attempt");
                let Retry = Error.Code == "Storage.Failure" && Attempt < MaxAttempts;
                let Delay = 1000_u64 << (Attempt as u32).min(8);
                sqlx::query("UPDATE MemoryCaptures SET State=?,ErrorCode=?,NextAttemptAt=?,LeaseUntil=0 WHERE Id=?")
                    .bind(if Retry {"Pending"} else {"Failed"}).bind(Error.Code)
                    .bind(Now.saturating_add(Delay).min(ArmillaryServerPorts::Limits::ExactInteger) as i64).bind(&Lease.Id)
                    .execute(&mut **Transaction).await.map_err(Database)?;
            }
        }
        let Row = sqlx::query("SELECT * FROM MemoryCaptures WHERE Id=?")
            .bind(&Lease.Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Result = View(&Row)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }

    pub async fn RetryMemoryCapture(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
    ) -> Result<MemoryCaptureView> {
        MemoryArchiveAccess::Authorize(Archive, Workspace)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        super::MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Changed = sqlx::query("UPDATE MemoryCaptures SET State='Pending',Attempt=0,LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,NextAttemptAt=0,ErrorCode=NULL,Archive=? WHERE Id=? AND Authority=? AND SpaceId=? AND State='Failed' AND LeaseEpoch=?")
            .bind(Encode(Archive)?).bind(Id).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId)
            .bind(i64::try_from(Epoch).map_err(Database)?).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Fault::New(
                "Memory.CaptureConflict",
                "Capture changed or is not retryable",
            ));
        }
        let Row = sqlx::query("SELECT * FROM MemoryCaptures WHERE Id=?")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Result = View(&Row)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
}

/// Schema step 49: collection policies keep their revision and record limit.
/// Whether messages and tool results were collected is no longer a policy.
pub(super) async fn RewritePolicies(Transaction: &mut Transaction<'_, Sqlite>) -> sqlx::Result<()> {
    fn Strip(Value: &mut serde_json::Value) -> bool {
        let mut Changed = false;
        match Value {
            serde_json::Value::Object(Fields) => {
                if Fields.contains_key("VisibleMessages") && Fields.contains_key("MaxRecordBytes") {
                    for Key in ["VisibleMessages", "AssistantText", "ToolResults"] {
                        Changed |= Fields.remove(Key).is_some();
                    }
                }
                for Child in Fields.values_mut() {
                    Changed |= Strip(Child);
                }
            }
            serde_json::Value::Array(Items) => {
                for Child in Items {
                    Changed |= Strip(Child);
                }
            }
            _ => {}
        }
        Changed
    }
    for (Table, Column) in [("Configs", "Body"), ("MemoryCaptures", "Policy")] {
        let Rows = sqlx::query(&format!("SELECT rowid AS Row,{Column} AS Value FROM {Table} WHERE {Column} LIKE '%\"VisibleMessages\"%'"))
            .fetch_all(&mut **Transaction).await?;
        for Row in Rows {
            let Ok(mut Value) = serde_json::from_str::<serde_json::Value>(Row.get("Value")) else {
                continue;
            };
            if Strip(&mut Value) {
                sqlx::query(&format!("UPDATE {Table} SET {Column}=? WHERE rowid=?"))
                    .bind(Value.to_string())
                    .bind(Row.get::<i64, _>("Row"))
                    .execute(&mut **Transaction)
                    .await?;
            }
        }
    }
    Ok(())
}
