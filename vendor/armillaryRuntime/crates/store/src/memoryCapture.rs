use super::*;
use armillaryCore::{memoryArchive, memoryCapture};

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
    let row = sqlx::query("SELECT r.snapshot,s.workspaceId,s.anonymous FROM runs r JOIN sessions s ON s.id=r.sessionId WHERE r.id=? AND s.id=?")
        .bind(run).bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
    let workspace: String = row.get("workspaceId");
    // An anonymous Session's transcript is never captured.
    if row.get::<bool, _>("anonymous") {
        return Ok((workspace, Vec::new()));
    }
    let snapshot: SessionSnapshot = decode(row.get("snapshot"))?;
    memoryCapture::validatePolicy(&snapshot, Some(&workspace), None)?;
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
    sqlx::query("INSERT INTO memoryCaptures(id,authority,spaceId,sourceId,workspaceId,archive,policy,provenance,messageId,blockIndex,callRunId,callId,state) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'pending') ON CONFLICT(authority,spaceId,sourceId) DO NOTHING")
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
            if let Some(input) = memoryCapture::messageSource(session, run, message, index) {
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
            let input = memoryCapture::toolSource(session, run, call, result)?;
            enqueue(transaction, &archive, &policy, &workspace, &input).await?;
        }
    }
    Ok(())
}

fn view(row: &SqliteRow) -> Result<MemoryCaptureView> {
    Ok(MemoryCaptureView {
        id: row.get("id"),
        space: MemorySpaceIdentity {
            authority: row.get("authority"),
            spaceId: row.get("spaceId"),
        },
        sourceId: row.get("sourceId"),
        provenance: decode(row.get("provenance"))?,
        state: decode(&encode(&row.get::<String, _>("state"))?)?,
        attempt: row.get::<i64, _>("attempt") as u64,
        leaseEpoch: row.get::<i64, _>("leaseEpoch") as u64,
        nextAttemptAt: row.get::<i64, _>("nextAttemptAt") as u64,
        source: row
            .get::<Option<String>, _>("source")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        errorCode: row.get("errorCode"),
    })
}

async fn pinnedInput(
    transaction: &mut Transaction<'_, Sqlite>,
    row: &SqliteRow,
) -> Result<MemorySourceWrite> {
    if let Some(input) = row.get::<Option<String>, _>("scopedInput") {
        let input: MemorySourceWrite = decode(&input)?;
        if input.provenance.execution.is_none() {
            return Err(memoryArchive::invalid(
                "Private capture lacks its execution identity",
            ));
        }
        return Ok(input);
    }
    let provenance: MemorySourceProvenance = decode(row.get("provenance"))?;
    let session = provenance
        .sessionId
        .as_deref()
        .ok_or_else(|| memoryArchive::invalid("Capture has no source Session"))?;
    let run = provenance
        .runId
        .as_deref()
        .ok_or_else(|| memoryArchive::invalid("Capture has no source Run"))?;
    if let Some(messageId) = row.get::<Option<String>, _>("messageId") {
        let body: String =
            sqlx::query_scalar("SELECT body FROM messages WHERE id=? AND sessionId=? AND runId=?")
                .bind(messageId)
                .bind(session)
                .bind(run)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        let message: Message = decode(&body)?;
        let block = provenance
            .blockIndex
            .ok_or_else(|| memoryArchive::invalid("Pinned message has no block index"))?;
        return memoryCapture::messageSource(session, run, &message, block as usize)
            .ok_or_else(|| memoryArchive::invalid("Pinned message block is not visible text"));
    }
    let callId: String = row.get("callId");
    let result = sqlx::query("SELECT c.intent,c.result FROM calls c JOIN runs r ON r.id=c.runId WHERE c.runId=? AND c.callId=? AND r.sessionId=?")
        .bind(run).bind(callId).bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
    memoryCapture::toolSource(
        session,
        run,
        &decode(result.get("intent"))?,
        &decode(result.get::<String, _>("result").as_str())?,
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
        super::memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let changed=sqlx::query("UPDATE memoryCaptures SET state='cancelled',leaseEpoch=leaseEpoch+1,leaseUntil=0,errorCode='memory.captureCancelled',scopedInput=NULL,messageId=NULL,blockIndex=NULL,callRunId=NULL,callId=NULL WHERE id=? AND authority=? AND spaceId=? AND state IN ('pending','running','failed') AND leaseEpoch=?")
            .bind(id).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(i64::try_from(epoch).map_err(database)?)
            .execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(Fault::new(
                "memory.captureConflict",
                "Capture changed or already committed",
            ));
        }
        let row = sqlx::query("SELECT * FROM memoryCaptures WHERE id=?")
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
        memoryArchive::authorize(archive, workspace)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        super::memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let rows = sqlx::query("SELECT * FROM memoryCaptures WHERE authority=? AND spaceId=? ORDER BY sequence DESC LIMIT 100")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_all(&mut *transaction).await.map_err(database)?;
        Ok(MemoryCaptureList {
            items: rows.iter().map(view).collect::<Result<_>>()?,
        })
    }

    /// Claims work independently of Session lifecycle. Abandoned leases become
    /// available by deadline; reopening the Host never replays the source tool.
    pub async fn claimMemoryCapture(&self, now: u64, leaseMs: u64) -> Result<Option<CaptureLease>> {
        if !(crate::limits::MEMORY_LEASE_MIN_MS..=crate::limits::MEMORY_LEASE_MAX_MS)
            .contains(&leaseMs)
            || now > armillaryCore::limits::EXACT_TIMESTAMP_MS
        {
            return Err(memoryArchive::invalid("Invalid capture lease bounds"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE memoryCaptures SET state='failed',errorCode='memory.captureAttempts' WHERE state='running' AND leaseUntil<=? AND attempt>=?")
            .bind(now as i64).bind(MAX_ATTEMPTS).execute(&mut **transaction).await.map_err(database)?;
        let row = sqlx::query("SELECT id,leaseEpoch FROM memoryCaptures WHERE attempt<? AND ((state='pending' AND nextAttemptAt<=?) OR (state='running' AND leaseUntil<=?)) ORDER BY sequence LIMIT 1")
            .bind(MAX_ATTEMPTS).bind(now as i64).bind(now as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
        let lease = if let Some(row) = row {
            let lease = CaptureLease {
                id: row.get("id"),
                epoch: row.get::<i64, _>("leaseEpoch") as u64 + 1,
            };
            sqlx::query("UPDATE memoryCaptures SET state='running',attempt=attempt+1,leaseEpoch=?,leaseUntil=?,errorCode=NULL WHERE id=?")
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
        let row = sqlx::query("SELECT * FROM memoryCaptures WHERE id=? AND state='running' AND leaseEpoch=? AND leaseUntil>?")
            .bind(&lease.id).bind(lease.epoch as i64).bind(i64::try_from(now).map_err(database)?)
            .fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(||Fault::new("memory.captureLease", "Capture lease is no longer current"))?;
        let archive: MemoryArchiveDefinition = decode(row.get("archive"))?;
        let policy: MemoryCollectionPolicy = decode(row.get("policy"))?;
        let workspace: String = row.get("workspaceId");
        savepoint(&mut transaction, "captureWrite").await?;
        let result = async {
            let input = pinnedInput(&mut transaction, &row).await?;
            if input.sourceId != row.get::<String, _>("sourceId")
                || encode(&input.provenance)? != row.get::<String, _>("provenance")
            {
                return Err(memoryArchive::invalid("Pinned capture identity changed"));
            }
            if input.content.len() as u64 > policy.maxRecordBytes {
                return Err(Fault::new(
                    "memory.quota",
                    "Capture exceeds the pinned record byte limit",
                ));
            }
            super::memoryArchive::writeTransaction(&mut transaction, &archive, &workspace, &input)
                .await
        }
        .await;
        match endSavepoint(&mut transaction, "captureWrite", result).await? {
            Ok(version) => {
                sqlx::query("UPDATE memoryCaptures SET state='captured',source=?,scopedInput=NULL,messageId=NULL,blockIndex=NULL,callRunId=NULL,callId=NULL,leaseUntil=0 WHERE id=?")
                    .bind(encode(&version.source)?).bind(&lease.id).execute(&mut **transaction).await.map_err(database)?;
            }
            Err(error) => {
                let attempt = row.get::<i64, _>("attempt");
                let retry = error.code == "storage.failure" && attempt < MAX_ATTEMPTS;
                let delay = 1000_u64 << (attempt as u32).min(8);
                sqlx::query("UPDATE memoryCaptures SET state=?,errorCode=?,nextAttemptAt=?,leaseUntil=0 WHERE id=?")
                    .bind(if retry {"pending"} else {"failed"}).bind(error.code)
                    .bind(now.saturating_add(delay).min(armillaryCore::limits::EXACT_INTEGER) as i64).bind(&lease.id)
                    .execute(&mut **transaction).await.map_err(database)?;
            }
        }
        let row = sqlx::query("SELECT * FROM memoryCaptures WHERE id=?")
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
        memoryArchive::authorize(archive, workspace)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        super::memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let changed = sqlx::query("UPDATE memoryCaptures SET state='pending',attempt=0,leaseEpoch=leaseEpoch+1,leaseUntil=0,nextAttemptAt=0,errorCode=NULL,archive=? WHERE id=? AND authority=? AND spaceId=? AND state='failed' AND leaseEpoch=?")
            .bind(encode(archive)?).bind(id).bind(&archive.identity.authority).bind(&archive.identity.spaceId)
            .bind(i64::try_from(epoch).map_err(database)?).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(Fault::new(
                "memory.captureConflict",
                "Capture changed or is not retryable",
            ));
        }
        let row = sqlx::query("SELECT * FROM memoryCaptures WHERE id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
}
