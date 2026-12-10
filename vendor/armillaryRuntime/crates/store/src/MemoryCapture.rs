use super::*;
use ArmillaryCore::{MemoryArchiveAccess, MemoryCapture};

const MAX_ATTEMPTS: i64 = 5;

#[derive(Clone, Debug)]
pub struct CaptureLease {
    pub id: String,
    pub epoch: u64,
}

async fn bindings(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
) -> Result<(
    String,
    Vec<(MemoryArchiveDefinition, MemoryCollectionPolicy)>,
)> {
    let row = sqlx::query("SELECT r.Snapshot,s.WorkspaceId,s.Anonymous FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND s.Id=?")
        .bind(run).bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
    let workspace: String = row.get("WorkspaceId");
    // An anonymous Session's transcript is never captured.
    if row.get::<bool, _>("Anonymous") {
        return Ok((workspace, Vec::new()));
    }
    let snapshot: SessionSnapshot = decode(row.get("Snapshot"))?;
    MemoryCapture::validatePolicy(&snapshot, Some(&workspace), None)?;
    let mut out = Vec::new();
    if let Some(policy) = &snapshot.recipe.sourceMemory {
        for (alias, binding) in &policy.bindings {
            out.push((
                snapshot.memoryArchives.as_ref().expect("validated")[alias].clone(),
                binding.policy.clone(),
            ));
        }
    }
    Ok((workspace, out))
}

pub(super) async fn enqueue(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
    policy: &MemoryCollectionPolicy,
    workspace: &str,
    input: &MemorySourceWrite,
) -> Result<String> {
    let key = digest(encode(&json!([archive.identity, input.sourceId]))?.as_bytes());
    let provenance = &input.provenance;
    let message = (provenance.kind == MemorySourceKind::Message).then_some(&provenance.recordId);
    let call = provenance.callId.as_ref();
    sqlx::query("INSERT INTO MemoryCaptures(Id,Authority,SpaceId,SourceId,WorkspaceId,Archive,Policy,Provenance,MessageId,BlockIndex,CallRunId,CallId,State) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'pending') ON CONFLICT(Authority,SpaceId,SourceId) DO NOTHING")
        .bind(&key).bind(&archive.identity.authority).bind(&archive.identity.spaceId)
        .bind(&input.sourceId).bind(workspace).bind(encode(archive)?).bind(encode(policy)?)
        .bind(encode(provenance)?).bind(message).bind(provenance.blockIndex.map(|index| index as i64))
        .bind(call.and(provenance.runId.as_ref())).bind(call)
        .execute(&mut **transaction).await.map_err(database)?;
    Ok(key)
}

pub(super) async fn messageTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    message: &Message,
) -> Result<()> {
    if !matches!(message.role.as_str(), "user" | "assistant") {
        return Ok(());
    }
    let (workspace, bindings) = bindings(transaction, session, run).await?;
    for (archive, policy) in bindings {
        if !policy.visibleMessages || (message.role == "assistant" && !policy.assistantText) {
            continue;
        }
        for index in 0..message.blocks.len() {
            if let Some(input) = MemoryCapture::messageSource(session, run, message, index) {
                enqueue(transaction, &archive, &policy, &workspace, &input).await?;
            }
        }
    }
    Ok(())
}

/// Enqueues the result of a call whose tool declares capture.
pub(super) async fn toolTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    call: &ToolCall,
    result: &ToolResult,
) -> Result<()> {
    let (workspace, bindings) = bindings(transaction, session, run).await?;
    for (archive, policy) in bindings {
        if policy.toolResults {
            let input = MemoryCapture::toolSource(session, run, call, result)?;
            enqueue(transaction, &archive, &policy, &workspace, &input).await?;
        }
    }
    Ok(())
}

fn view(row: &SqliteRow) -> Result<MemoryCaptureView> {
    Ok(MemoryCaptureView {
        id: row.get("Id"),
        space: MemorySpaceIdentity {
            authority: row.get("Authority"),
            spaceId: row.get("SpaceId"),
        },
        sourceId: row.get("SourceId"),
        provenance: decode(row.get("Provenance"))?,
        state: decode(&encode(&row.get::<String, _>("State"))?)?,
        attempt: row.get::<i64, _>("Attempt") as u64,
        leaseEpoch: row.get::<i64, _>("LeaseEpoch") as u64,
        nextAttemptAt: row.get::<i64, _>("NextAttemptAt") as u64,
        source: row
            .get::<Option<String>, _>("Source")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        errorCode: row.get("ErrorCode"),
    })
}

async fn pinnedInput(
    transaction: &mut Transaction<'_, Sqlite>,
    row: &SqliteRow,
) -> Result<MemorySourceWrite> {
    if let Some(input) = row.get::<Option<String>, _>("ScopedInput") {
        let input: MemorySourceWrite = decode(&input)?;
        if input.provenance.execution.is_none() {
            return Err(MemoryArchiveAccess::invalid(
                "Private capture lacks its execution identity",
            ));
        }
        return Ok(input);
    }
    let provenance: MemorySourceProvenance = decode(row.get("Provenance"))?;
    let session = provenance
        .sessionId
        .as_deref()
        .ok_or_else(|| MemoryArchiveAccess::invalid("Capture has no source Session"))?;
    let run = provenance
        .runId
        .as_deref()
        .ok_or_else(|| MemoryArchiveAccess::invalid("Capture has no source Run"))?;
    if let Some(messageId) = row.get::<Option<String>, _>("MessageId") {
        let body: String =
            sqlx::query_scalar("SELECT Body FROM Messages WHERE Id=? AND SessionId=? AND RunId=?")
                .bind(messageId)
                .bind(session)
                .bind(run)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        let message: Message = decode(&body)?;
        let block = provenance
            .blockIndex
            .ok_or_else(|| MemoryArchiveAccess::invalid("Pinned message has no block index"))?;
        return MemoryCapture::messageSource(session, run, &message, block as usize)
            .ok_or_else(|| MemoryArchiveAccess::invalid("Pinned message block is not visible text"));
    }
    let callId: String = row.get("CallId");
    let result = sqlx::query("SELECT c.Intent,c.Result FROM Calls c JOIN Runs r ON r.Id=c.RunId WHERE c.RunId=? AND c.CallId=? AND r.SessionId=?")
        .bind(run).bind(callId).bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
    MemoryCapture::toolSource(
        session,
        run,
        &decode(result.get("Intent"))?,
        &decode(result.get::<String, _>("Result").as_str())?,
    )
}

impl Store {
    pub async fn cancelMemoryCapture(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        id: &str,
        epoch: u64,
    ) -> Result<MemoryCaptureView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        super::MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let changed=sqlx::query("UPDATE MemoryCaptures SET State='cancelled',LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode='memory.captureCancelled',ScopedInput=NULL,MessageId=NULL,BlockIndex=NULL,CallRunId=NULL,CallId=NULL WHERE Id=? AND Authority=? AND SpaceId=? AND State IN ('pending','running','failed') AND LeaseEpoch=?")
            .bind(id).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(i64::try_from(epoch).map_err(database)?)
            .execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(Fault::new(
                "memory.captureConflict",
                "Capture changed or already committed",
            ));
        }
        let row = sqlx::query("SELECT * FROM MemoryCaptures WHERE Id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn memoryCaptures(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
    ) -> Result<MemoryCaptureList> {
        MemoryArchiveAccess::authorize(archive, workspace)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        super::MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let rows = sqlx::query("SELECT * FROM MemoryCaptures WHERE Authority=? AND SpaceId=? ORDER BY Sequence DESC LIMIT 100")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_all(&mut *transaction).await.map_err(database)?;
        Ok(MemoryCaptureList {
            items: rows.iter().map(view).collect::<Result<_>>()?,
        })
    }

    /// Claims work independently of Session lifecycle. Abandoned leases become
    /// available by deadline; reopening the Host never replays the source tool.
    pub async fn claimMemoryCapture(&self, now: u64, leaseMs: u64) -> Result<Option<CaptureLease>> {
        if !(crate::Limits::MEMORY_LEASE_MIN_MS..=crate::Limits::MEMORY_LEASE_MAX_MS)
            .contains(&leaseMs)
            || now > ArmillaryCore::Limits::EXACT_TIMESTAMP_MS
        {
            return Err(MemoryArchiveAccess::invalid("Invalid capture lease bounds"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE MemoryCaptures SET State='failed',ErrorCode='memory.captureAttempts' WHERE State='running' AND LeaseUntil<=? AND Attempt>=?")
            .bind(now as i64).bind(MAX_ATTEMPTS).execute(&mut **transaction).await.map_err(database)?;
        let row = sqlx::query("SELECT Id,LeaseEpoch FROM MemoryCaptures WHERE Attempt<? AND ((State='pending' AND NextAttemptAt<=?) OR (State='running' AND LeaseUntil<=?)) ORDER BY Sequence LIMIT 1")
            .bind(MAX_ATTEMPTS).bind(now as i64).bind(now as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
        let lease = if let Some(row) = row {
            let lease = CaptureLease {
                id: row.get("Id"),
                epoch: row.get::<i64, _>("LeaseEpoch") as u64 + 1,
            };
            sqlx::query("UPDATE MemoryCaptures SET State='running',Attempt=Attempt+1,LeaseEpoch=?,LeaseUntil=?,ErrorCode=NULL WHERE Id=?")
                .bind(lease.epoch as i64).bind((now+leaseMs) as i64).bind(&lease.id).execute(&mut **transaction).await.map_err(database)?;
            Some(lease)
        } else {
            None
        };
        transaction.commit().await.map_err(database)?;
        Ok(lease)
    }

    pub async fn completeMemoryCapture(
        &self,
        lease: &CaptureLease,
        now: u64,
    ) -> Result<MemoryCaptureView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM MemoryCaptures WHERE Id=? AND State='running' AND LeaseEpoch=? AND LeaseUntil>?")
            .bind(&lease.id).bind(lease.epoch as i64).bind(i64::try_from(now).map_err(database)?)
            .fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(||Fault::new("memory.captureLease", "Capture lease is no longer current"))?;
        let archive: MemoryArchiveDefinition = decode(row.get("Archive"))?;
        let policy: MemoryCollectionPolicy = decode(row.get("Policy"))?;
        let workspace: String = row.get("WorkspaceId");
        savepoint(&mut transaction, "captureWrite").await?;
        let result = async {
            let input = pinnedInput(&mut transaction, &row).await?;
            if input.sourceId != row.get::<String, _>("SourceId")
                || encode(&input.provenance)? != row.get::<String, _>("Provenance")
            {
                return Err(MemoryArchiveAccess::invalid("Pinned capture identity changed"));
            }
            if input.content.len() as u64 > policy.maxRecordBytes {
                return Err(Fault::new(
                    "memory.quota",
                    "Capture exceeds the pinned record byte limit",
                ));
            }
            super::MemoryArchive::writeTransaction(&mut transaction, &archive, &workspace, &input)
                .await
        }
        .await;
        match endSavepoint(&mut transaction, "captureWrite", result).await? {
            Ok(version) => {
                sqlx::query("UPDATE MemoryCaptures SET State='captured',Source=?,ScopedInput=NULL,MessageId=NULL,BlockIndex=NULL,CallRunId=NULL,CallId=NULL,LeaseUntil=0 WHERE Id=?")
                    .bind(encode(&version.source)?).bind(&lease.id).execute(&mut **transaction).await.map_err(database)?;
            }
            Err(error) => {
                let attempt = row.get::<i64, _>("Attempt");
                let retry = error.code == "storage.failure" && attempt < MAX_ATTEMPTS;
                let delay = 1000_u64 << (attempt as u32).min(8);
                sqlx::query("UPDATE MemoryCaptures SET State=?,ErrorCode=?,NextAttemptAt=?,LeaseUntil=0 WHERE Id=?")
                    .bind(if retry {"pending"} else {"failed"}).bind(error.code)
                    .bind(now.saturating_add(delay).min(ArmillaryCore::Limits::EXACT_INTEGER) as i64).bind(&lease.id)
                    .execute(&mut **transaction).await.map_err(database)?;
            }
        }
        let row = sqlx::query("SELECT * FROM MemoryCaptures WHERE Id=?")
            .bind(&lease.id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }

    pub async fn retryMemoryCapture(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        id: &str,
        epoch: u64,
    ) -> Result<MemoryCaptureView> {
        MemoryArchiveAccess::authorize(archive, workspace)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        super::MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let changed = sqlx::query("UPDATE MemoryCaptures SET State='pending',Attempt=0,LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,NextAttemptAt=0,ErrorCode=NULL,Archive=? WHERE Id=? AND Authority=? AND SpaceId=? AND State='failed' AND LeaseEpoch=?")
            .bind(encode(archive)?).bind(id).bind(&archive.identity.authority).bind(&archive.identity.spaceId)
            .bind(i64::try_from(epoch).map_err(database)?).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(Fault::new(
                "memory.captureConflict",
                "Capture changed or is not retryable",
            ));
        }
        let row = sqlx::query("SELECT * FROM MemoryCaptures WHERE Id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
}
